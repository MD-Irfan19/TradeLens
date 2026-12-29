"""CLI entry point for Phase 2 TradeLens global data ingestion."""

import argparse
import json
import sys
from collections.abc import Sequence
from pathlib import Path

from tradelens.common.exceptions import TradeLensError
from tradelens.common.logging import configure_logging
from tradelens.common.settings import load_settings
from tradelens.ingestion.config import load_ingestion_context
from tradelens.ingestion.runner import plan_ingestion, run_ingestion


def _parse_csv_str(raw: str | None) -> list[str] | None:
    if not raw:
        return None
    items = [part.strip() for part in raw.split(",") if part.strip()]
    return items or None


def _parse_csv_int(raw: str | None) -> list[int] | None:
    if not raw:
        return None
    return [int(part.strip()) for part in raw.split(",") if part.strip()]


def build_parser() -> argparse.ArgumentParser:
    """Create the CLI argument parser for run_ingestion."""
    parser = argparse.ArgumentParser(description="Run or plan TradeLens Phase 2 data ingestion.")
    parser.add_argument(
        "--config",
        type=Path,
        default=Path("config/ingestion.yaml"),
        help="Path to ingestion YAML configuration.",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Plan requests and report counts/budget without HTTP calls or state changes.",
    )
    parser.add_argument(
        "--source",
        choices=("all", "comtrade", "world_bank"),
        default="all",
        help="Select which configured source(s) to include.",
    )
    parser.add_argument(
        "--importers",
        type=str,
        default=None,
        help="Comma-separated importer ISO3 codes (e.g., IND,CHN).",
    )
    parser.add_argument(
        "--commodities",
        type=str,
        default=None,
        help="Comma-separated HS codes (e.g., 151211,8542).",
    )
    parser.add_argument(
        "--years",
        type=str,
        default=None,
        help="Comma-separated reporting years (e.g., 2022,2023).",
    )
    parser.add_argument(
        "--retry-failed",
        action="store_true",
        help="Re-attempt requests previously marked as failed.",
    )
    parser.add_argument(
        "--max-calls",
        type=int,
        default=None,
        help="Stop cleanly after attempting at most N non-skipped requests.",
    )
    parser.add_argument(
        "--json",
        action="store_true",
        help="Print plan or run summary as machine-readable JSON.",
    )
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    """Validate config, plan or run ingestion, and return process exit code."""
    parser = build_parser()
    args = parser.parse_args(argv)

    settings = load_settings()
    secrets = []
    raw_key = settings.comtrade_api_key.get_secret_value().strip()
    if raw_key:
        secrets.append(raw_key)
    raw_db = settings.database_url.get_secret_value().strip()
    if raw_db:
        secrets.append(raw_db)
    configure_logging(log_dir=settings.log_dir, secrets=secrets)

    try:
        ctx = load_ingestion_context(args.config)
        importers = _parse_csv_str(args.importers)
        commodities = _parse_csv_str(args.commodities)
        years = _parse_csv_int(args.years)

        if args.dry_run:
            plan = plan_ingestion(
                ctx,
                settings,
                source_filter=args.source,
                importers=importers,
                commodities=commodities,
                years=years,
            )
            payload = {
                "dry_run": True,
                "config_hash": plan.config_hash,
                "generated_utc": plan.generated_utc,
                "total_planned_requests": plan.total_planned,
                "counts_by_provider": plan.counts_by_provider(),
                "counts_by_initial_status": plan.counts_by_status(),
                "pending_by_provider": plan.pending_counts_by_provider(),
                "comtrade_daily_limit": plan.comtrade_daily_limit,
                "comtrade_daily_used_today": plan.comtrade_daily_used_today,
                "comtrade_daily_remaining_today": plan.comtrade_daily_remaining_today,
                "estimated_comtrade_utc_days": plan.estimated_comtrade_utc_days,
                "warnings": plan.warnings,
            }
            if args.json:
                print(json.dumps(payload, indent=2))
            else:
                print(f"Dry-run ingestion plan (config_hash={plan.config_hash[:12]}...)")
                print(f"  Total planned requests: {plan.total_planned}")
                print(f"  By provider:            {plan.counts_by_provider()}")
                print(f"  By current state:       {plan.counts_by_status()}")
                print(f"  Pending by provider:    {plan.pending_counts_by_provider()}")
                print(
                    f"  Comtrade UTC budget:    {plan.comtrade_daily_used_today}/"
                    f"{plan.comtrade_daily_limit} used today "
                    f"({plan.comtrade_daily_remaining_today} remaining, "
                    f"est. {plan.estimated_comtrade_utc_days} UTC day(s))"
                )
                for w in plan.warnings:
                    print(f"  WARNING: {w}")
            return 0

        if ctx.config.sources.comtrade.enabled and args.source in ("all", "comtrade"):
            settings.require_comtrade_api_key()

        summary = run_ingestion(
            ctx,
            settings,
            dry_run=False,
            source_filter=args.source,
            importers=importers,
            commodities=commodities,
            years=years,
            retry_failed=args.retry_failed,
            max_calls=args.max_calls,
        )
        if args.json:
            print(json.dumps(summary.to_dict(), indent=2))
        else:
            print(f"Ingestion run {summary.run_id} finished")
            print(f"  Total planned:   {summary.total_planned_requests}")
            print(f"  Completed:       {summary.completed_requests}")
            print(f"  Skipped (cache): {summary.skipped_requests}")
            print(f"  Empty:           {summary.empty_responses}")
            print(f"  Partial:         {summary.partial_requests}")
            print(f"  Failed:          {summary.failed_requests}")
            print(f"  Pending/deferred:{summary.pending_requests}")
            print(f"  Live API calls:  {summary.live_api_calls} ({summary.live_calls_by_provider})")
            print(f"  Summary path:    {summary.summary_path}")
        return 1 if summary.failed_requests > 0 else 0
    except (TradeLensError, ValueError) as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
