"""CLI entrypoint to run Alembic migrations and idempotent PostgreSQL bulk loading."""

import argparse
import json
import sys

from tradelens.common.logging import configure_logging
from tradelens.common.settings import load_settings
from tradelens.database import load_database


def main() -> int:
    parser = argparse.ArgumentParser(
        description="Run TradeLens Alembic migrations and idempotent PostgreSQL bulk load."
    )
    parser.add_argument("--schema", default=None, help="Target PostgreSQL schema (default public).")
    parser.add_argument(
        "--skip-upgrade",
        action="store_true",
        help="Skip running alembic upgrade head before loading.",
    )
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
    summary = load_database(settings, schema=args.schema, upgrade=not args.skip_upgrade)
    if args.json:
        print(json.dumps(summary.to_dict(), indent=2))
    else:
        print(
            f"Database load complete (schema={summary.schema}): "
            f"inserted={summary.total_inserted}, updated={summary.total_updated}, "
            f"skipped={summary.total_skipped}, rejected={summary.total_rejected}"
        )
    return 0


if __name__ == "__main__":
    sys.exit(main())
