"""Phase 1 smoke test for UN Comtrade API connectivity, archival, and call tracking."""

from tradelens.common.logging import configure_logging
from tradelens.common.settings import load_settings
from tradelens.ingestion.comtrade_client import ComtradeClient


def main() -> None:
    """Run one bounded UN Comtrade API query and print secret-free diagnostics."""
    settings = load_settings()
    api_key = settings.require_comtrade_api_key()
    configure_logging(log_dir=settings.log_dir, secrets=[api_key])

    bronze_root = settings.data_root / "bronze" / "comtrade"
    call_state_path = settings.data_root / "cache" / "comtrade_daily_calls.json"

    with ComtradeClient(
        api_key=settings.comtrade_api_key,
        base_url=settings.comtrade_base_url,
        rate_limit_seconds=settings.comtrade_rate_limit_seconds,
        daily_call_limit=settings.comtrade_daily_call_limit,
        timeout_seconds=settings.comtrade_timeout_seconds,
        bronze_root=bronze_root,
        call_state_path=call_state_path,
    ) as client:
        result = client.fetch(
            reporter_code=699,  # India
            partner_code=0,  # World
            cmd_code="151211",
            period=2023,
            flow_code="M",
            max_records=10,
            max_pages=1,
            archive=True,
        )

    print(f"Records returned: {len(result.records)}")
    print(f"Pages fetched: {result.pages_fetched}")
    print(f"HTTP calls made: {result.total_http_calls}")
    print(f"Daily calls used: {result.daily_calls_used}/{result.daily_call_limit}")
    print(f"Truncated at max_pages: {result.truncated}")

    for archived in result.archived_files:
        print(f"Archived raw JSON: {archived.raw_path}")
        print(f"Archived metadata: {archived.meta_path}")
        print(f"Archive status: {archived.status} (checksum={archived.response_checksum[:12]}...)")

    if result.records:
        sample = result.records[0]
        summary_fields = (
            "period",
            "reporterCode",
            "partnerCode",
            "cmdCode",
            "flowCode",
            "classificationCode",
            "primaryValue",
            "isReported",
            "isAggregate",
        )
        preview = {field: sample.get(field) for field in summary_fields}
        print(f"Sample record summary: {preview}")


if __name__ == "__main__":
    main()
