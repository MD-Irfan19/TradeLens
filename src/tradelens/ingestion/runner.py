"""Deterministic request planning, idempotent execution, resume, and run summaries."""

import logging
import math
import uuid
from collections import Counter
from collections.abc import Sequence
from dataclasses import asdict, dataclass, field
from datetime import UTC, datetime
from typing import Any

from tradelens.common.exceptions import ComtradeError, DailyCallLimitError, WorldBankError
from tradelens.common.settings import Settings
from tradelens.ingestion.archive import (
    ArchivedResponse,
    atomic_write_json,
    compute_config_hash,
    compute_request_hash,
    strip_url_query,
    validate_archived_response,
)
from tradelens.ingestion.checkpoints import CheckpointEntry, CheckpointStore, SingleProcessLock
from tradelens.ingestion.comtrade_client import (
    ComtradeClient,
    DailyCallTracker,
    build_comtrade_query_params,
)
from tradelens.ingestion.config import LoadedIngestionContext
from tradelens.ingestion.world_bank_client import (
    WorldBankClient,
    build_world_bank_endpoint,
    build_world_bank_query_params,
)

logger = logging.getLogger("tradelens.ingestion.runner")


@dataclass(frozen=True, slots=True)
class PlannedRequest:
    """Single deterministic HTTP ingestion request in a planned run."""

    request_hash: str
    request_key: str
    provider: str
    request_type: str
    endpoint_url: str
    params: dict[str, str]
    period_label: str | None
    initial_status: str  # skipped | pending | partial | failed
    meta: dict[str, Any] = field(default_factory=dict)
    existing_archive: ArchivedResponse | None = None
    existing_checkpoint: CheckpointEntry | None = None


@dataclass(slots=True)
class IngestionPlan:
    """Inspection-ready execution plan computed before any HTTP calls are made."""

    config_hash: str
    generated_utc: str
    requests: list[PlannedRequest]
    comtrade_daily_limit: int
    comtrade_daily_used_today: int
    comtrade_daily_remaining_today: int
    estimated_comtrade_utc_days: int
    warnings: list[str] = field(default_factory=list)

    @property
    def total_planned(self) -> int:
        return len(self.requests)

    def counts_by_provider(self) -> dict[str, int]:
        return dict(sorted(Counter(r.provider for r in self.requests).items()))

    def counts_by_status(self) -> dict[str, int]:
        return dict(sorted(Counter(r.initial_status for r in self.requests).items()))

    def pending_counts_by_provider(self) -> dict[str, int]:
        return dict(
            sorted(
                Counter(r.provider for r in self.requests if r.initial_status != "skipped").items()
            )
        )


@dataclass(slots=True)
class IngestionRunSummary:
    """Machine-readable run summary where every planned request has one final status."""

    run_id: str
    dry_run: bool
    started_utc: str
    finished_utc: str
    config_hash: str
    total_planned_requests: int
    completed_requests: int
    skipped_requests: int
    empty_responses: int
    partial_requests: int
    failed_requests: int
    pending_requests: int
    retry_count: int
    live_api_calls: int
    live_calls_by_provider: dict[str, int]
    archived_response_count: int
    budget_exhausted: bool
    summary_path: str | None
    errors: list[dict[str, str]] = field(default_factory=list)
    warnings: list[str] = field(default_factory=list)

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


def _chunked(items: Sequence[str], size: int) -> list[list[str]]:
    return [list(items[i : i + size]) for i in range(0, len(items), size)]


def _build_comtrade_requests(
    ctx: LoadedIngestionContext,
    *,
    importer_filter: set[str] | None,
    commodity_filter: set[str] | None,
    year_filter: set[int] | None,
) -> list[tuple[str, str, dict[str, str], dict[str, Any]]]:
    c_cfg = ctx.config.sources.comtrade
    commodities = [c for c in ctx.commodity_codes if not commodity_filter or c in commodity_filter]
    years = [y for y in ctx.config.scope.years if not year_filter or y in year_filter]
    importers = [
        imp
        for imp in ctx.importers
        if not importer_filter or str(imp["reporter_iso3"]).upper() in importer_filter
    ]

    raw_specs: list[tuple[str, str, dict[str, str], dict[str, Any]]] = []
    for pattern in c_cfg.request_patterns:
        if pattern == "global_exporter_world":
            for cmd in commodities:
                for year in years:
                    params = build_comtrade_query_params(
                        cmd_code=cmd,
                        period=year,
                        flow_code="X",
                        reporter_code=None,
                        partner_code=0,
                        partner2_code=c_cfg.partner2_code,
                        customs_code=c_cfg.customs_code,
                        mot_code=c_cfg.mot_code,
                        max_records=c_cfg.max_records,
                        include_desc=c_cfg.include_desc,
                        offset=0,
                    )
                    key = f"comtrade:global_exporter_world:{cmd}:{year}"
                    meta = {
                        "cmd_code": cmd,
                        "period": year,
                        "flow_code": "X",
                        "reporter_code": None,
                        "partner_code": 0,
                    }
                    raw_specs.append((key, pattern, params, meta))
        elif pattern == "exporter_to_importer":
            for imp in importers:
                imp_iso3 = str(imp["reporter_iso3"]).upper()
                imp_code = int(imp["reporter_code"])
                for cmd in commodities:
                    for year in years:
                        params = build_comtrade_query_params(
                            cmd_code=cmd,
                            period=year,
                            flow_code="X",
                            reporter_code=None,
                            partner_code=imp_code,
                            partner2_code=c_cfg.partner2_code,
                            customs_code=c_cfg.customs_code,
                            mot_code=c_cfg.mot_code,
                            max_records=c_cfg.max_records,
                            include_desc=c_cfg.include_desc,
                            offset=0,
                        )
                        key = f"comtrade:exporter_to_importer:{imp_iso3}:{cmd}:{year}"
                        meta = {
                            "cmd_code": cmd,
                            "period": year,
                            "flow_code": "X",
                            "reporter_code": None,
                            "partner_code": imp_code,
                            "importer_iso3": imp_iso3,
                        }
                        raw_specs.append((key, pattern, params, meta))
        elif pattern == "importer_bilateral":
            for imp in importers:
                imp_iso3 = str(imp["reporter_iso3"]).upper()
                imp_code = int(imp["reporter_code"])
                for cmd in commodities:
                    for year in years:
                        params = build_comtrade_query_params(
                            cmd_code=cmd,
                            period=year,
                            flow_code="M",
                            reporter_code=imp_code,
                            partner_code=None,
                            partner2_code=c_cfg.partner2_code,
                            customs_code=c_cfg.customs_code,
                            mot_code=c_cfg.mot_code,
                            max_records=c_cfg.max_records,
                            include_desc=c_cfg.include_desc,
                            offset=0,
                        )
                        key = f"comtrade:importer_bilateral:{imp_iso3}:{cmd}:{year}"
                        meta = {
                            "cmd_code": cmd,
                            "period": year,
                            "flow_code": "M",
                            "reporter_code": imp_code,
                            "partner_code": None,
                            "importer_iso3": imp_iso3,
                        }
                        raw_specs.append((key, pattern, params, meta))
    return raw_specs


def plan_ingestion(
    ctx: LoadedIngestionContext,
    settings: Settings,
    *,
    source_filter: str = "all",
    importers: Sequence[str] | None = None,
    commodities: Sequence[str] | None = None,
    years: Sequence[int] | None = None,
) -> IngestionPlan:
    """Compute canonical requests and classify skipped vs pending/partial/failed states."""
    if source_filter not in ("all", "comtrade", "world_bank"):
        raise ValueError(f"Unsupported source_filter: {source_filter!r}")

    cfg = ctx.config
    data_root = settings.data_root
    comtrade_bronze_root = data_root / cfg.storage.comtrade_bronze_subdir
    wb_bronze_root = data_root / cfg.storage.world_bank_bronze_subdir
    checkpoint_store = CheckpointStore(data_root / cfg.storage.checkpoint_path)

    importer_filter = {i.strip().upper() for i in importers} if importers else None
    commodity_filter = {str(c).strip() for c in commodities} if commodities else None
    year_filter = set(years) if years else None

    planned: list[PlannedRequest] = []
    seen_hashes: set[str] = set()
    warnings: list[str] = []

    if cfg.sources.comtrade.enabled and source_filter in ("all", "comtrade"):
        endpoint = strip_url_query(cfg.sources.comtrade.endpoint_url)
        specs = _build_comtrade_requests(
            ctx,
            importer_filter=importer_filter,
            commodity_filter=commodity_filter,
            year_filter=year_filter,
        )
        for key, req_type, params, meta in specs:
            req_hash = compute_request_hash(endpoint, params)
            if req_hash in seen_hashes:
                continue
            seen_hashes.add(req_hash)

            cp = checkpoint_store.get(req_hash)
            valid_archive = validate_archived_response(
                bronze_root=comtrade_bronze_root,
                endpoint_url=endpoint,
                params=params,
                provider="comtrade",
            )

            if valid_archive is not None:
                initial_status = "skipped"
            else:
                if cp is not None and cp.is_complete:
                    warnings.append(
                        f"Checkpoint for {key} ({req_hash[:12]}) claimed complete, but valid "
                        "archive is missing or checksum mismatched; re-queuing."
                    )
                    initial_status = "pending"
                elif cp is not None and cp.status in ("partial", "failed"):
                    initial_status = cp.status
                else:
                    initial_status = "pending"

            planned.append(
                PlannedRequest(
                    request_hash=req_hash,
                    request_key=key,
                    provider="comtrade",
                    request_type=req_type,
                    endpoint_url=endpoint,
                    params=params,
                    period_label=params["period"],
                    initial_status=initial_status,
                    meta=meta,
                    existing_archive=valid_archive,
                    existing_checkpoint=cp,
                )
            )

    if cfg.sources.world_bank.enabled and source_filter in ("all", "world_bank"):
        wb_cfg = cfg.sources.world_bank
        selected_years = sorted(y for y in cfg.scope.years if not year_filter or y in year_filter)
        if selected_years:
            date_range = f"{selected_years[0]}:{selected_years[-1]}"
            period_label = f"{selected_years[0]}-{selected_years[-1]}"
            countries = ctx.sovereign_iso3_codes
            if importer_filter:
                countries = [c for c in countries if c in importer_filter]
            batches = _chunked(countries, wb_cfg.batch_size) if countries else []

            for batch_idx, batch in enumerate(batches):
                for indicator in wb_cfg.indicators:
                    endpoint = build_world_bank_endpoint(wb_cfg.base_url, batch, indicator)
                    params = build_world_bank_query_params(
                        date_range=date_range,
                        per_page=wb_cfg.per_page,
                        page=1,
                    )
                    req_hash = compute_request_hash(endpoint, params)
                    if req_hash in seen_hashes:
                        continue
                    seen_hashes.add(req_hash)

                    cp = checkpoint_store.get(req_hash)
                    valid_archive = validate_archived_response(
                        bronze_root=wb_bronze_root,
                        endpoint_url=endpoint,
                        params=params,
                        provider="world_bank",
                        period_label=period_label,
                    )
                    key = f"world_bank:indicator:{indicator}:batch{batch_idx}:{period_label}"

                    if valid_archive is not None:
                        initial_status = "skipped"
                    elif cp is not None and cp.is_complete:
                        warnings.append(
                            f"Checkpoint for {key} ({req_hash[:12]}) claimed complete, but valid "
                            "archive is missing or checksum mismatched; re-queuing."
                        )
                        initial_status = "pending"
                    elif cp is not None and cp.status in ("partial", "failed"):
                        initial_status = cp.status
                    else:
                        initial_status = "pending"

                    planned.append(
                        PlannedRequest(
                            request_hash=req_hash,
                            request_key=key,
                            provider="world_bank",
                            request_type="world_bank_indicator",
                            endpoint_url=endpoint,
                            params=params,
                            period_label=period_label,
                            initial_status=initial_status,
                            meta={
                                "indicator": indicator,
                                "countries": batch,
                                "date_range": date_range,
                            },
                            existing_archive=valid_archive,
                            existing_checkpoint=cp,
                        )
                    )

    tracker = DailyCallTracker(
        daily_limit=cfg.sources.comtrade.daily_call_limit,
        state_path=data_root / cfg.storage.call_state_path,
    )
    pending_comtrade = sum(
        1 for r in planned if r.provider == "comtrade" and r.initial_status != "skipped"
    )
    remaining_today = tracker.remaining
    if pending_comtrade == 0:
        est_days = 0
    elif pending_comtrade <= remaining_today:
        est_days = 1
    else:
        leftover = pending_comtrade - remaining_today
        est_days = 1 + math.ceil(leftover / cfg.sources.comtrade.daily_call_limit)

    config_hash = compute_config_hash(cfg.model_dump(mode="json"))
    return IngestionPlan(
        config_hash=config_hash,
        generated_utc=datetime.now(UTC).isoformat(),
        requests=planned,
        comtrade_daily_limit=cfg.sources.comtrade.daily_call_limit,
        comtrade_daily_used_today=tracker.count,
        comtrade_daily_remaining_today=remaining_today,
        estimated_comtrade_utc_days=est_days,
        warnings=warnings,
    )


def run_ingestion(
    ctx: LoadedIngestionContext,
    settings: Settings,
    *,
    dry_run: bool = False,
    source_filter: str = "all",
    importers: Sequence[str] | None = None,
    commodities: Sequence[str] | None = None,
    years: Sequence[int] | None = None,
    retry_failed: bool = False,
    max_calls: int | None = None,
    comtrade_client: ComtradeClient | None = None,
    world_bank_client: WorldBankClient | None = None,
) -> IngestionRunSummary:
    """Execute planned ingestion requests with checkpoints, archival, and budget guardrails."""
    run_id = datetime.now(UTC).strftime("%Y%m%dT%H%M%SZ") + "-" + uuid.uuid4().hex[:8]
    started_utc = datetime.now(UTC).isoformat()

    plan = plan_ingestion(
        ctx,
        settings,
        source_filter=source_filter,
        importers=importers,
        commodities=commodities,
        years=years,
    )

    if dry_run:
        status_counts = plan.counts_by_status()
        finished_utc = datetime.now(UTC).isoformat()
        return IngestionRunSummary(
            run_id=run_id,
            dry_run=True,
            started_utc=started_utc,
            finished_utc=finished_utc,
            config_hash=plan.config_hash,
            total_planned_requests=plan.total_planned,
            completed_requests=0,
            skipped_requests=status_counts.get("skipped", 0),
            empty_responses=0,
            partial_requests=status_counts.get("partial", 0),
            failed_requests=status_counts.get("failed", 0),
            pending_requests=status_counts.get("pending", 0),
            retry_count=0,
            live_api_calls=0,
            live_calls_by_provider={},
            archived_response_count=status_counts.get("skipped", 0),
            budget_exhausted=False,
            summary_path=None,
            errors=[],
            warnings=list(plan.warnings),
        )

    cfg = ctx.config
    data_root = settings.data_root
    lock_path = data_root / cfg.storage.lock_path
    checkpoint_store = CheckpointStore(data_root / cfg.storage.checkpoint_path)

    final_statuses: dict[str, str] = {}
    errors: list[dict[str, str]] = []
    warnings = list(plan.warnings)
    total_retries = 0
    calls_by_provider: Counter[str] = Counter()
    comtrade_budget_exhausted = False
    max_calls_reached = False
    executed_requests = 0

    with SingleProcessLock(lock_path):
        owns_comtrade = comtrade_client is None
        owns_wb = world_bank_client is None
        ct_client = comtrade_client or ComtradeClient(
            api_key=settings.comtrade_api_key,
            base_url=cfg.sources.comtrade.endpoint_url,
            rate_limit_seconds=cfg.sources.comtrade.rate_limit_seconds,
            daily_call_limit=cfg.sources.comtrade.daily_call_limit,
            timeout_seconds=cfg.sources.comtrade.timeout_seconds,
            max_retries=cfg.sources.comtrade.max_retries,
            bronze_root=data_root / cfg.storage.comtrade_bronze_subdir,
            call_state_path=data_root / cfg.storage.call_state_path,
        )
        wb_client = world_bank_client or WorldBankClient(
            base_url=cfg.sources.world_bank.base_url,
            rate_limit_seconds=cfg.sources.world_bank.rate_limit_seconds,
            timeout_seconds=cfg.sources.world_bank.timeout_seconds,
            max_retries=cfg.sources.world_bank.max_retries,
            bronze_root=data_root / cfg.storage.world_bank_bronze_subdir,
        )

        try:
            for req in plan.requests:
                if req.initial_status == "skipped" and req.existing_archive is not None:
                    final_statuses[req.request_hash] = "skipped"
                    arch = req.existing_archive
                    if req.existing_checkpoint is None or not req.existing_checkpoint.is_complete:
                        checkpoint_store.upsert(
                            CheckpointEntry(
                                request_hash=req.request_hash,
                                request_key=req.request_key,
                                provider=req.provider,
                                endpoint_url=req.endpoint_url,
                                params=req.params,
                                status=arch.status,
                                is_complete=True,
                                attempt_count=(
                                    req.existing_checkpoint.attempt_count
                                    if req.existing_checkpoint
                                    else 1
                                ),
                                retry_count=(
                                    req.existing_checkpoint.retry_count
                                    if req.existing_checkpoint
                                    else 0
                                ),
                                last_execution_utc=datetime.now(UTC).isoformat(),
                                archive_raw_path=str(arch.raw_path),
                                archive_meta_path=str(arch.meta_path),
                                response_checksum=arch.response_checksum,
                                record_count=arch.record_count,
                                last_error=None,
                            )
                        )
                    continue

                if req.initial_status == "failed" and not retry_failed:
                    final_statuses[req.request_hash] = "failed"
                    errors.append(
                        {
                            "request_hash": req.request_hash,
                            "request_key": req.request_key,
                            "provider": req.provider,
                            "error": (
                                req.existing_checkpoint.last_error
                                if req.existing_checkpoint and req.existing_checkpoint.last_error
                                else "Previously failed (pass --retry-failed to re-attempt)"
                            ),
                        }
                    )
                    continue

                if max_calls is not None and executed_requests >= max_calls:
                    max_calls_reached = True
                    final_statuses[req.request_hash] = (
                        "partial" if req.initial_status == "partial" else "pending"
                    )
                    continue

                if req.provider == "comtrade" and comtrade_budget_exhausted:
                    final_statuses[req.request_hash] = (
                        "partial" if req.initial_status == "partial" else "pending"
                    )
                    continue

                prev_attempts = (
                    req.existing_checkpoint.attempt_count if req.existing_checkpoint else 0
                )
                prev_retries = req.existing_checkpoint.retry_count if req.existing_checkpoint else 0
                executed_requests += 1

                if req.provider == "comtrade":
                    calls_before = ct_client.session_http_calls
                    try:
                        res = ct_client.fetch(
                            cmd_code=req.meta["cmd_code"],
                            period=req.meta["period"],
                            flow_code=req.meta["flow_code"],
                            reporter_code=req.meta["reporter_code"],
                            partner_code=req.meta["partner_code"],
                            partner2_code=cfg.sources.comtrade.partner2_code,
                            customs_code=cfg.sources.comtrade.customs_code,
                            mot_code=cfg.sources.comtrade.mot_code,
                            max_records=cfg.sources.comtrade.max_records,
                            include_desc=cfg.sources.comtrade.include_desc,
                            max_pages=cfg.sources.comtrade.max_pages,
                            archive=True,
                            ingestion_run_id=run_id,
                        )
                    except DailyCallLimitError as exc:
                        calls_by_provider["comtrade"] += ct_client.session_http_calls - calls_before
                        comtrade_budget_exhausted = True
                        warnings.append(str(exc))
                        final_statuses[req.request_hash] = (
                            "partial" if req.initial_status == "partial" else "pending"
                        )
                        continue
                    except ComtradeError as exc:
                        calls_by_provider["comtrade"] += ct_client.session_http_calls - calls_before
                        err_retries = (
                            ct_client.call_records[-1].retry_count if ct_client.call_records else 0
                        )
                        total_retries += err_retries
                        checkpoint_store.upsert(
                            CheckpointEntry(
                                request_hash=req.request_hash,
                                request_key=req.request_key,
                                provider="comtrade",
                                endpoint_url=req.endpoint_url,
                                params=req.params,
                                status="failed",
                                is_complete=False,
                                attempt_count=prev_attempts + 1,
                                retry_count=prev_retries + err_retries,
                                last_execution_utc=datetime.now(UTC).isoformat(),
                                last_error=f"{type(exc).__name__}: {exc}",
                            )
                        )
                        final_statuses[req.request_hash] = "failed"
                        errors.append(
                            {
                                "request_hash": req.request_hash,
                                "request_key": req.request_key,
                                "provider": "comtrade",
                                "error": f"{type(exc).__name__}: {exc}",
                            }
                        )
                        continue

                    calls_by_provider["comtrade"] += res.total_http_calls
                    call_retries = sum(c.retry_count for c in res.call_records)
                    total_retries += call_retries
                    arch = res.archived_files[-1]

                    if res.truncated or arch.status == "partial":
                        status_label = "partial"
                        is_done = False
                        warn_msg = (
                            f"Comtrade query {req.request_key} returned {len(res.records)} "
                            f"records and stopped as partial; partition further before "
                            "treating as complete."
                        )
                        warnings.append(warn_msg)
                        last_err: str | None = warn_msg
                    elif arch.status == "empty":
                        status_label = "empty"
                        is_done = True
                        last_err = None
                    else:
                        status_label = "complete"
                        is_done = True
                        last_err = None

                    checkpoint_store.upsert(
                        CheckpointEntry(
                            request_hash=req.request_hash,
                            request_key=req.request_key,
                            provider="comtrade",
                            endpoint_url=req.endpoint_url,
                            params=req.params,
                            status=status_label,
                            is_complete=is_done,
                            attempt_count=prev_attempts + 1,
                            retry_count=prev_retries + call_retries,
                            last_execution_utc=datetime.now(UTC).isoformat(),
                            archive_raw_path=str(arch.raw_path),
                            archive_meta_path=str(arch.meta_path),
                            response_checksum=arch.response_checksum,
                            record_count=len(res.records),
                            last_error=last_err,
                        )
                    )
                    final_statuses[req.request_hash] = (
                        "completed" if status_label == "complete" else status_label
                    )

                else:
                    calls_before = wb_client.session_http_calls
                    try:
                        wb_res = wb_client.fetch_indicator(
                            countries=req.meta["countries"],
                            indicator=req.meta["indicator"],
                            date_range=req.meta["date_range"],
                            per_page=cfg.sources.world_bank.per_page,
                            max_pages=cfg.sources.world_bank.max_pages,
                            archive=True,
                            ingestion_run_id=run_id,
                        )
                    except WorldBankError as exc:
                        calls_by_provider["world_bank"] += (
                            wb_client.session_http_calls - calls_before
                        )
                        err_retries = (
                            wb_client.call_records[-1].retry_count if wb_client.call_records else 0
                        )
                        total_retries += err_retries
                        checkpoint_store.upsert(
                            CheckpointEntry(
                                request_hash=req.request_hash,
                                request_key=req.request_key,
                                provider="world_bank",
                                endpoint_url=req.endpoint_url,
                                params=req.params,
                                status="failed",
                                is_complete=False,
                                attempt_count=prev_attempts + 1,
                                retry_count=prev_retries + err_retries,
                                last_execution_utc=datetime.now(UTC).isoformat(),
                                last_error=f"{type(exc).__name__}: {exc}",
                            )
                        )
                        final_statuses[req.request_hash] = "failed"
                        errors.append(
                            {
                                "request_hash": req.request_hash,
                                "request_key": req.request_key,
                                "provider": "world_bank",
                                "error": f"{type(exc).__name__}: {exc}",
                            }
                        )
                        continue

                    calls_by_provider["world_bank"] += wb_res.total_http_calls
                    call_retries = sum(c.retry_count for c in wb_res.call_records)
                    total_retries += call_retries
                    first_arch = wb_res.archived_files[0]

                    if wb_res.truncated:
                        status_label = "partial"
                        is_done = False
                        warn_msg = (
                            f"World Bank query {req.request_key} stopped at max_pages before "
                            "retrieving all pages."
                        )
                        warnings.append(warn_msg)
                        last_err = warn_msg
                    elif len(wb_res.records) == 0:
                        status_label = "empty"
                        is_done = True
                        last_err = None
                    else:
                        status_label = "complete"
                        is_done = True
                        last_err = None

                    checkpoint_store.upsert(
                        CheckpointEntry(
                            request_hash=req.request_hash,
                            request_key=req.request_key,
                            provider="world_bank",
                            endpoint_url=req.endpoint_url,
                            params=req.params,
                            status=status_label,
                            is_complete=is_done,
                            attempt_count=prev_attempts + 1,
                            retry_count=prev_retries + call_retries,
                            last_execution_utc=datetime.now(UTC).isoformat(),
                            archive_raw_path=str(first_arch.raw_path),
                            archive_meta_path=str(first_arch.meta_path),
                            response_checksum=first_arch.response_checksum,
                            record_count=len(wb_res.records),
                            last_error=last_err,
                        )
                    )
                    final_statuses[req.request_hash] = (
                        "completed" if status_label == "complete" else status_label
                    )
        finally:
            if owns_comtrade:
                ct_client.close()
            if owns_wb:
                wb_client.close()

    if max_calls_reached:
        warnings.append(f"Stopped after reaching --max-calls={max_calls}; run again to resume.")

    status_counts = Counter(final_statuses.values())
    archived_count = (
        status_counts["completed"]
        + status_counts["skipped"]
        + status_counts["empty"]
        + status_counts["partial"]
    )
    finished_utc = datetime.now(UTC).isoformat()
    summary_file = data_root / cfg.storage.summaries_dir / f"{run_id}.json"

    summary = IngestionRunSummary(
        run_id=run_id,
        dry_run=False,
        started_utc=started_utc,
        finished_utc=finished_utc,
        config_hash=plan.config_hash,
        total_planned_requests=plan.total_planned,
        completed_requests=status_counts["completed"],
        skipped_requests=status_counts["skipped"],
        empty_responses=status_counts["empty"],
        partial_requests=status_counts["partial"],
        failed_requests=status_counts["failed"],
        pending_requests=status_counts["pending"],
        retry_count=total_retries,
        live_api_calls=sum(calls_by_provider.values()),
        live_calls_by_provider=dict(sorted(calls_by_provider.items())),
        archived_response_count=archived_count,
        budget_exhausted=comtrade_budget_exhausted,
        summary_path=str(summary_file),
        errors=errors,
        warnings=warnings,
    )
    atomic_write_json(summary_file, summary.to_dict())
    return summary
