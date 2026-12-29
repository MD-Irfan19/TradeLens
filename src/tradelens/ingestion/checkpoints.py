"""Persistent file-based ingestion checkpoints and single-process run lock."""

import json
import os
from collections.abc import Mapping
from dataclasses import asdict, dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from tradelens.common.exceptions import CheckpointError
from tradelens.ingestion.archive import atomic_write_json

VALID_CHECKPOINT_STATUSES = frozenset({"pending", "complete", "empty", "partial", "failed"})
_CHECKPOINT_SCHEMA_VERSION = "1.0"


def _is_strict_int(value: Any) -> bool:
    return isinstance(value, int) and not isinstance(value, bool)


@dataclass(frozen=True, slots=True)
class CheckpointEntry:
    """Persistent checkpoint record for one canonical API request."""

    request_hash: str
    request_key: str
    provider: str
    endpoint_url: str
    params: dict[str, str]
    status: str
    is_complete: bool
    attempt_count: int = 0
    retry_count: int = 0
    last_execution_utc: str | None = None
    archive_raw_path: str | None = None
    archive_meta_path: str | None = None
    response_checksum: str | None = None
    record_count: int | None = None
    last_error: str | None = None

    @classmethod
    def from_dict(cls, raw: Mapping[str, Any]) -> "CheckpointEntry":
        """Parse and strictly validate a stored checkpoint dictionary."""
        req_hash = raw.get("request_hash")
        req_key = raw.get("request_key")
        provider = raw.get("provider")
        endpoint_url = raw.get("endpoint_url")
        params = raw.get("params")
        status = raw.get("status")
        is_complete = raw.get("is_complete")
        attempt_count = raw.get("attempt_count", 0)
        retry_count = raw.get("retry_count", 0)
        record_count = raw.get("record_count")

        if not isinstance(req_hash, str) or not req_hash:
            raise CheckpointError("Checkpoint entry missing valid 'request_hash'.")
        if not isinstance(req_key, str) or not req_key:
            raise CheckpointError(f"Checkpoint {req_hash[:12]} missing valid 'request_key'.")
        if not isinstance(provider, str) or not provider:
            raise CheckpointError(f"Checkpoint {req_hash[:12]} missing valid 'provider'.")
        if not isinstance(endpoint_url, str) or not endpoint_url:
            raise CheckpointError(f"Checkpoint {req_hash[:12]} missing valid 'endpoint_url'.")
        if not isinstance(params, dict) or not all(
            isinstance(k, str) and isinstance(v, str) for k, v in params.items()
        ):
            raise CheckpointError(f"Checkpoint {req_hash[:12]} has invalid 'params'.")
        if status not in VALID_CHECKPOINT_STATUSES:
            raise CheckpointError(f"Checkpoint {req_hash[:12]} has invalid status {status!r}.")
        if not isinstance(is_complete, bool):
            raise CheckpointError(f"Checkpoint {req_hash[:12]} has non-bool 'is_complete'.")
        if status in ("partial", "failed", "pending") and is_complete:
            raise CheckpointError(
                f"Checkpoint {req_hash[:12]} inconsistently marked complete with status={status!r}."
            )
        if not _is_strict_int(attempt_count) or attempt_count < 0:
            raise CheckpointError(f"Checkpoint {req_hash[:12]} has invalid 'attempt_count'.")
        if not _is_strict_int(retry_count) or retry_count < 0:
            raise CheckpointError(f"Checkpoint {req_hash[:12]} has invalid 'retry_count'.")
        if record_count is not None and (not _is_strict_int(record_count) or record_count < 0):
            raise CheckpointError(f"Checkpoint {req_hash[:12]} has invalid 'record_count'.")

        return cls(
            request_hash=req_hash,
            request_key=req_key,
            provider=provider,
            endpoint_url=endpoint_url,
            params=dict(params),
            status=status,
            is_complete=is_complete,
            attempt_count=attempt_count,
            retry_count=retry_count,
            last_execution_utc=raw.get("last_execution_utc"),
            archive_raw_path=raw.get("archive_raw_path"),
            archive_meta_path=raw.get("archive_meta_path"),
            response_checksum=raw.get("response_checksum"),
            record_count=record_count,
            last_error=raw.get("last_error"),
        )


class CheckpointStore:
    """Atomic JSON file checkpoint store keyed by canonical request_hash."""

    def __init__(self, state_path: Path) -> None:
        self.state_path = state_path
        self._entries: dict[str, CheckpointEntry] = {}
        self.load()

    def load(self) -> None:
        """Load and validate checkpoints from disk, raising CheckpointError on corruption."""
        if not self.state_path.exists():
            self._entries = {}
            return
        try:
            payload = json.loads(self.state_path.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError) as exc:
            raise CheckpointError(
                f"Corrupted or unreadable checkpoint file at {self.state_path}: {exc}"
            ) from exc

        if not isinstance(payload, dict) or not isinstance(payload.get("entries"), dict):
            raise CheckpointError(
                f"Invalid checkpoint file structure at {self.state_path}: expected object "
                "with 'entries' mapping."
            )

        loaded: dict[str, CheckpointEntry] = {}
        for key, raw_entry in payload["entries"].items():
            if not isinstance(raw_entry, Mapping):
                raise CheckpointError(
                    f"Invalid checkpoint entry for hash {key!r} in {self.state_path}."
                )
            entry = CheckpointEntry.from_dict(raw_entry)
            if entry.request_hash != key:
                raise CheckpointError(
                    f"Checkpoint key mismatch in {self.state_path}: key={key!r}, "
                    f"request_hash={entry.request_hash!r}."
                )
            loaded[key] = entry
        self._entries = loaded

    def get(self, request_hash: str) -> CheckpointEntry | None:
        """Return the checkpoint entry for request_hash, if recorded."""
        return self._entries.get(request_hash)

    def all_entries(self) -> dict[str, CheckpointEntry]:
        """Return a shallow copy of all checkpoint entries keyed by request_hash."""
        return dict(self._entries)

    def upsert(self, entry: CheckpointEntry, *, persist: bool = True) -> None:
        """Insert or update a checkpoint entry and atomically persist when requested."""
        if entry.status in ("partial", "failed", "pending") and entry.is_complete:
            raise CheckpointError(
                f"Refusing to mark {entry.status!r} request {entry.request_hash[:12]} as complete."
            )
        self._entries[entry.request_hash] = entry
        if persist:
            self.save()

    def save(self) -> None:
        """Atomically persist all checkpoint entries to disk."""
        payload = {
            "version": _CHECKPOINT_SCHEMA_VERSION,
            "updated_utc": datetime.now(UTC).isoformat(),
            "entries": {k: asdict(v) for k, v in sorted(self._entries.items())},
        }
        atomic_write_json(self.state_path, payload)


class SingleProcessLock:
    """Exclusive single-process lockfile guard to prevent concurrent ingestion corruption."""

    def __init__(self, lock_path: Path) -> None:
        self.lock_path = lock_path
        self._acquired = False

    def __enter__(self) -> "SingleProcessLock":
        self.lock_path.parent.mkdir(parents=True, exist_ok=True)
        flags = os.O_CREAT | os.O_EXCL | os.O_WRONLY
        try:
            fd = os.open(self.lock_path, flags)
        except FileExistsError as exc:
            raise CheckpointError(
                f"Ingestion lock already exists at {self.lock_path}. "
                "Ensure no other ingestion process is running before removing stale locks."
            ) from exc

        try:
            info = json.dumps(
                {"pid": os.getpid(), "acquired_utc": datetime.now(UTC).isoformat()}
            ).encode("utf-8")
            with os.fdopen(fd, "wb") as handle:
                handle.write(info)
                handle.flush()
            self._acquired = True
        except Exception:
            self.lock_path.unlink(missing_ok=True)
            raise
        return self

    def __exit__(self, *args: object) -> None:
        if self._acquired:
            self.lock_path.unlink(missing_ok=True)
            self._acquired = False
