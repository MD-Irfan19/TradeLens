"""Tests for atomic persistent checkpoints and single-process lock guards."""

from pathlib import Path

import pytest

from tradelens.common.exceptions import CheckpointError
from tradelens.ingestion.checkpoints import (
    CheckpointEntry,
    CheckpointStore,
    SingleProcessLock,
)


def _sample_entry(*, status: str = "complete", is_complete: bool = True) -> CheckpointEntry:
    return CheckpointEntry(
        request_hash="abc123def456",
        request_key="comtrade:global_exporter_world:151211:2023",
        provider="comtrade",
        endpoint_url="https://comtradeapi.un.org/data/v1/get/C/A/HS",
        params={"cmdCode": "151211", "period": "2023"},
        status=status,
        is_complete=is_complete,
        attempt_count=1,
        retry_count=0,
        last_execution_utc="2026-12-27T00:00:00+00:00",
        record_count=84 if status == "complete" else None,
    )


def test_checkpoint_upsert_persists_and_reloads(tmp_path: Path) -> None:
    cp_path = tmp_path / "cache" / "checkpoints.json"
    store = CheckpointStore(cp_path)
    entry = _sample_entry()
    store.upsert(entry)

    reloaded = CheckpointStore(cp_path)
    got = reloaded.get("abc123def456")
    assert got == entry
    assert not list((tmp_path / "cache").glob("*.tmp"))


def test_checkpoint_rejects_inconsistent_completion_and_corruption(tmp_path: Path) -> None:
    cp_path = tmp_path / "checkpoints.json"
    store = CheckpointStore(cp_path)

    for bad_status in ("partial", "failed", "pending"):
        with pytest.raises(CheckpointError, match="Refusing to mark"):
            store.upsert(_sample_entry(status=bad_status, is_complete=True))

    cp_path.write_text("{invalid json", encoding="utf-8")
    with pytest.raises(CheckpointError, match="Corrupted or unreadable"):
        CheckpointStore(cp_path)

    cp_path.write_text(
        '{"entries": {"h1": {"request_hash": "h1", "request_key": "k", "provider": "comtrade", '
        '"endpoint_url": "https://x", "params": {}, "status": "complete", '
        '"is_complete": true, "attempt_count": true}}}',
        encoding="utf-8",
    )
    with pytest.raises(CheckpointError, match="invalid 'attempt_count'"):
        CheckpointStore(cp_path)


def test_single_process_lock_blocks_concurrent_runs_and_releases(tmp_path: Path) -> None:
    lock_path = tmp_path / "cache" / "ingestion.lock"
    with SingleProcessLock(lock_path):
        assert lock_path.exists()
        with (
            pytest.raises(CheckpointError, match="lock already exists"),
            SingleProcessLock(lock_path),
        ):
            pass

    assert not lock_path.exists()
    with SingleProcessLock(lock_path):
        assert lock_path.exists()
    assert not lock_path.exists()
