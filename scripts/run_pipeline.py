"""CLI runner for TradeLens Phase 3 Bronze, Silver, Gold, and Quality pipelines."""

import argparse
import json
import sys

from tradelens.common.logging import configure_logging
from tradelens.common.settings import load_settings
from tradelens.pipeline import run_pipeline
from tradelens.quality import DEFAULT_MIRROR_DISCREPANCY_THRESHOLD


def main() -> int:
    parser = argparse.ArgumentParser(
        description="Run TradeLens Bronze, Silver, Gold, and Quality stages without API calls."
    )
    parser.add_argument(
        "--stage",
        choices=["bronze", "silver", "gold", "quality", "full"],
        default="full",
        help="Pipeline stage to execute (default: full).",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Validate configuration, Bronze archives, and existing Parquet without writing.",
    )
    parser.add_argument(
        "--no-spark",
        action="store_true",
        help="Use pure Pandas mode instead of local PySpark for small fixture testing.",
    )
    parser.add_argument(
        "--mirror-threshold",
        type=float,
        default=DEFAULT_MIRROR_DISCREPANCY_THRESHOLD,
        help="Relative CIF/FOB mirror discrepancy threshold (default: 0.25).",
    )
    parser.add_argument(
        "--load-db",
        action="store_true",
        help="Optionally load validated Silver/Gold datasets into PostgreSQL after run.",
    )
    parser.add_argument("--schema", default=None, help="PostgreSQL schema when --load-db is set.")
    parser.add_argument("--json", action="store_true", help="Emit JSON summary output.")
    args = parser.parse_args()

    settings = load_settings()
    configure_logging(
        log_dir=settings.log_dir,
        secrets=[
            settings.comtrade_api_key.get_secret_value(),
            settings.database_url.get_secret_value(),
        ],
    )
    summary = run_pipeline(
        settings,
        stage=args.stage,
        dry_run=args.dry_run,
        use_spark=not args.no_spark,
        mirror_discrepancy_threshold=args.mirror_threshold,
        load_db=args.load_db,
        db_schema=args.schema,
    )
    if args.json:
        print(json.dumps(summary.to_dict(), indent=2))
    else:
        print(
            f"Pipeline {summary.stage} (dry_run={summary.dry_run}, "
            f"run_id={summary.pipeline_run_id}): "
            f"outputs={summary.output_counts}, errors={len(summary.errors)}"
        )
    return 1 if summary.errors else 0


if __name__ == "__main__":
    sys.exit(main())
