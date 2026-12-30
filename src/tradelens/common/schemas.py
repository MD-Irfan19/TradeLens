"""Pandera DataFrame validation schemas shared across Bronze, Silver, Gold, and Quality."""

import pandas as pd
import pandera.pandas as pa
from pandera.pandas import Check, Column, DataFrameSchema

BRONZE_COMTRADE_SCHEMA = DataFrameSchema(
    columns={
        "reporterCode": Column(int, Check.ge(0), nullable=False, coerce=True),
        "reporterISO": Column(str, nullable=False, coerce=True),
        "reporterDesc": Column(str, nullable=False, coerce=True),
        "partnerCode": Column(int, Check.ge(0), nullable=False, coerce=True),
        "partnerISO": Column(str, nullable=False, coerce=True),
        "partnerDesc": Column(str, nullable=False, coerce=True),
        "partner2Code": Column(int, Check.ge(0), nullable=False, coerce=True),
        "customsCode": Column(str, nullable=False, coerce=True),
        "motCode": Column(int, nullable=False, coerce=True),
        "flowCode": Column(str, Check.isin(["M", "X", "RM", "RX"]), nullable=False, coerce=True),
        "flow": Column(str, Check.isin(["imports", "exports"]), nullable=False, coerce=True),
        "period": Column(str, nullable=False, coerce=True),
        "year": Column(int, Check.in_range(1990, 2100), nullable=False, coerce=True),
        "refYear": Column(int, Check.in_range(1990, 2100), nullable=False, coerce=True),
        "classificationCode": Column(str, nullable=False, coerce=True),
        "cmdCode": Column(str, nullable=False, coerce=True),
        "cmdDesc": Column(str, nullable=False, coerce=True),
        "aggrLevel": Column(int, nullable=False, coerce=True),
        "primaryValue": Column(float, nullable=True, coerce=True),
        "cifvalue": Column(float, nullable=True, coerce=True),
        "fobvalue": Column(float, nullable=True, coerce=True),
        "netWgt": Column(float, nullable=True, coerce=True),
        "grossWgt": Column(float, nullable=True, coerce=True),
        "qty": Column(float, nullable=True, coerce=True),
        "altQty": Column(float, nullable=True, coerce=True),
        "qtyUnitCode": Column(int, nullable=False, coerce=True),
        "qtyUnitAbbr": Column(str, nullable=False, coerce=True),
        "isReported": Column(bool, nullable=False, coerce=True),
        "isAggregate": Column(bool, nullable=False, coerce=True),
        "legacyEstimationFlag": Column(int, nullable=False, coerce=True),
        "isQtyEstimated": Column(bool, nullable=False, coerce=True),
        "isNetWgtEstimated": Column(bool, nullable=False, coerce=True),
        "source_request_hash": Column(str, Check.str_length(min_value=64), nullable=False),
        "source_request_type": Column(str, nullable=False),
        "source_run_id": Column(str, nullable=False),
        "source_ingestion_timestamp": Column(str, nullable=False),
        "source_checksum": Column(str, Check.str_length(min_value=64), nullable=False),
        "source_raw_path": Column(str, nullable=False),
    },
    coerce=True,
    strict=False,
)

BRONZE_WORLD_BANK_SCHEMA = DataFrameSchema(
    columns={
        "country_iso3": Column(str, Check.str_length(min_value=3, max_value=3), nullable=False),
        "country_id": Column(str, nullable=False, coerce=True),
        "country_name": Column(str, nullable=False, coerce=True),
        "indicator_id": Column(str, nullable=False, coerce=True),
        "indicator_name": Column(str, nullable=False, coerce=True),
        "year": Column(int, Check.in_range(1990, 2100), nullable=False, coerce=True),
        "value": Column(float, nullable=True, coerce=True),
        "unit": Column(str, nullable=False, coerce=True),
        "obs_status": Column(str, nullable=False, coerce=True),
        "decimal": Column(int, nullable=True, coerce=True),
        "source_request_hash": Column(str, Check.str_length(min_value=64), nullable=False),
        "source_run_id": Column(str, nullable=False),
        "source_ingestion_timestamp": Column(str, nullable=False),
        "source_checksum": Column(str, Check.str_length(min_value=64), nullable=False),
        "source_raw_path": Column(str, nullable=False),
    },
    coerce=True,
    strict=False,
)

SILVER_TRADE_SCHEMA = DataFrameSchema(
    columns={
        "observation_id": Column(str, Check.str_length(min_value=64), nullable=False, unique=True),
        "reporter_code": Column(int, Check.ge(0), nullable=False, coerce=True),
        "reporter_iso3": Column(str, nullable=False),
        "partner_code": Column(int, Check.ge(0), nullable=False, coerce=True),
        "partner_iso3": Column(str, nullable=False),
        "partner_type": Column(
            str,
            Check.isin(["country", "world_aggregate", "region_or_group", "special"]),
            nullable=False,
        ),
        "flow": Column(str, Check.isin(["import", "export"]), nullable=False),
        "year": Column(int, Check.in_range(1990, 2100), nullable=False, coerce=True),
        "period_basis": Column(str, Check.isin(["calendar", "fiscal"]), nullable=False),
        "classification": Column(str, Check.isin(["H2", "H3", "H4", "H5", "H6"]), nullable=False),
        "commodity_code": Column(str, nullable=False),
        "commodity_code_harmonized": Column(str, nullable=True),
        "hs_regime": Column(str, nullable=False),
        "trade_value_usd": Column(float, Check.ge(0.0), nullable=True, coerce=True),
        "net_weight_kg": Column(float, Check.ge(0.0), nullable=True, coerce=True),
        "quantity": Column(float, Check.ge(0.0), nullable=True, coerce=True),
        "quantity_unit": Column(str, nullable=True),
        "value_status": Column(str, Check.isin(["reported", "missing", "invalid"]), nullable=False),
        "is_mirror_fallback": Column(bool, nullable=False, coerce=True),
        "is_reexport_hub": Column(bool, nullable=False, coerce=True),
        "dq_flags": Column(object, nullable=False),
        "source_run_id": Column(str, nullable=False),
        "source_request_hash": Column(str, Check.str_length(min_value=64), nullable=False),
        "processing_version": Column(str, nullable=False),
    },
    coerce=False,
    strict=False,
)

SILVER_ECONOMIC_SCHEMA = DataFrameSchema(
    columns={
        "country_code": Column(int, Check.gt(0), nullable=False, coerce=True),
        "country_iso3": Column(str, Check.str_length(min_value=3, max_value=3), nullable=False),
        "indicator_code": Column(str, nullable=False),
        "year": Column(int, Check.in_range(1990, 2100), nullable=False, coerce=True),
        "value": Column(float, nullable=True, coerce=True),
        "value_status": Column(str, Check.isin(["reported", "missing", "invalid"]), nullable=False),
        "source_run_id": Column(str, nullable=False),
        "source_request_hash": Column(str, Check.str_length(min_value=64), nullable=False),
        "processing_version": Column(str, nullable=False),
    },
    coerce=False,
    strict=False,
)

GOLD_DEPENDENCY_SCHEMA = DataFrameSchema(
    columns={
        "importer_code": Column(int, Check.gt(0), nullable=False, coerce=True),
        "importer_iso3": Column(str, nullable=False),
        "commodity_code": Column(str, nullable=False),
        "hs_regime": Column(str, nullable=False),
        "supplier_code": Column(int, Check.gt(0), nullable=False, coerce=True),
        "supplier_iso3": Column(str, nullable=False),
        "supplier_type": Column(str, Check.isin(["country", "special"]), nullable=False),
        "year": Column(int, Check.in_range(1990, 2100), nullable=False, coerce=True),
        "import_value_usd": Column(float, Check.ge(0.0), nullable=True, coerce=True),
        "net_weight_kg": Column(float, Check.ge(0.0), nullable=True, coerce=True),
        "share": Column(float, Check.in_range(0.0, 1.0001), nullable=True, coerce=True),
        "rank": Column(pd.Int64Dtype(), Check.ge(1), nullable=True, coerce=True),
        "observation_status": Column(
            str, Check.isin(["active", "zero_reported", "unavailable"]), nullable=False
        ),
        "is_reexport_hub": Column(bool, nullable=False, coerce=True),
        "processing_version": Column(str, nullable=False),
        "config_hash": Column(str, nullable=False),
        "pipeline_run_id": Column(str, nullable=False),
    },
    unique=["importer_code", "commodity_code", "hs_regime", "supplier_code", "year"],
    strict=False,
)

GOLD_CONCENTRATION_SCHEMA = DataFrameSchema(
    columns={
        "importer_code": Column(int, Check.gt(0), nullable=False, coerce=True),
        "importer_iso3": Column(str, nullable=False),
        "commodity_code": Column(str, nullable=False),
        "hs_regime": Column(str, nullable=False),
        "year": Column(int, Check.in_range(1990, 2100), nullable=False, coerce=True),
        "total_import_value_usd": Column(float, Check.ge(0.0), nullable=True, coerce=True),
        "hhi": Column(float, Check.in_range(0.0, 10000.0001), nullable=True, coerce=True),
        "top1_share": Column(float, Check.in_range(0.0, 1.0001), nullable=True, coerce=True),
        "top3_share": Column(float, Check.in_range(0.0, 1.0001), nullable=True, coerce=True),
        "supplier_count": Column(int, Check.ge(0), nullable=False, coerce=True),
        "missing_supplier_count": Column(int, Check.ge(0), nullable=False, coerce=True),
        "reported_zero_count": Column(int, Check.ge(0), nullable=False, coerce=True),
        "processing_version": Column(str, nullable=False),
        "config_hash": Column(str, nullable=False),
        "pipeline_run_id": Column(str, nullable=False),
    },
    unique=["importer_code", "commodity_code", "hs_regime", "year"],
    strict=False,
)

GOLD_TRENDS_SCHEMA = DataFrameSchema(
    columns={
        "importer_code": Column(int, Check.gt(0), nullable=False, coerce=True),
        "importer_iso3": Column(str, nullable=False),
        "commodity_code": Column(str, nullable=False),
        "hs_regime": Column(str, nullable=False),
        "supplier_code": Column(int, Check.gt(0), nullable=False, coerce=True),
        "supplier_iso3": Column(str, nullable=False),
        "year": Column(int, Check.in_range(1990, 2100), nullable=False, coerce=True),
        "import_value_usd": Column(float, Check.ge(0.0), nullable=True, coerce=True),
        "share": Column(float, Check.in_range(0.0, 1.0001), nullable=True, coerce=True),
        "rank": Column(pd.Int64Dtype(), Check.ge(1), nullable=True, coerce=True),
        "yoy_growth": Column(float, nullable=True, coerce=True),
        "share_change": Column(float, Check.in_range(-1.0001, 1.0001), nullable=True, coerce=True),
        "rank_change": Column(pd.Int64Dtype(), nullable=True, coerce=True),
        "entry_exit_flag": Column(
            str, Check.isin(["initial", "continuing", "entry", "exit"]), nullable=False
        ),
        "volatility": Column(float, Check.ge(0.0), nullable=True, coerce=True),
        "processing_version": Column(str, nullable=False),
        "config_hash": Column(str, nullable=False),
        "pipeline_run_id": Column(str, nullable=False),
    },
    unique=["importer_code", "commodity_code", "hs_regime", "supplier_code", "year"],
    strict=False,
)

GOLD_EXPORTERS_SCHEMA = DataFrameSchema(
    columns={
        "importer_code": Column(int, Check.gt(0), nullable=False, coerce=True),
        "importer_iso3": Column(str, nullable=False),
        "commodity_code": Column(str, nullable=False),
        "hs_regime": Column(str, nullable=False),
        "exporter_code": Column(int, Check.gt(0), nullable=False, coerce=True),
        "exporter_iso3": Column(str, nullable=False),
        "exporter_type": Column(str, Check.isin(["country", "special"]), nullable=False),
        "year": Column(int, Check.in_range(1990, 2100), nullable=False, coerce=True),
        "world_exports_usd": Column(float, Check.ge(0.0), nullable=True, coerce=True),
        "exports_to_importer_usd": Column(float, Check.ge(0.0), nullable=True, coerce=True),
        "divertible_base_usd": Column(float, Check.ge(0.0), nullable=True, coerce=True),
        "exporter_rank": Column(pd.Int64Dtype(), Check.ge(1), nullable=True, coerce=True),
        "world_export_share": Column(
            float, Check.in_range(0.0, 1.0001), nullable=True, coerce=True
        ),
        "cumulative_world_share": Column(
            float, Check.in_range(0.0, 1.0001), nullable=True, coerce=True
        ),
        "availability_status": Column(
            str,
            Check.isin(
                [
                    "available",
                    "missing_world_exports",
                    "missing_bilateral_exports",
                    "missing_both",
                    "negative_divertible_base",
                    "regime_mismatch",
                ]
            ),
            nullable=False,
        ),
        "is_reexport_hub": Column(bool, nullable=False, coerce=True),
        "is_existing_supplier": Column(bool, nullable=False, coerce=True),
        "in_top90_pool": Column(bool, nullable=False, coerce=True),
        "in_dynamic_top90": Column(bool, nullable=False, coerce=True),
        "supplier_label": Column(
            str,
            Check.isin(
                ["existing_supplier", "potential_supplier", "reexport_hub", "disrupted", "excluded"]
            ),
            nullable=False,
        ),
        "processing_version": Column(str, nullable=False),
        "config_hash": Column(str, nullable=False),
        "pipeline_run_id": Column(str, nullable=False),
    },
    unique=["importer_code", "commodity_code", "hs_regime", "exporter_code", "year"],
    strict=False,
)

GOLD_SIMULATION_INPUTS_SCHEMA = DataFrameSchema(
    columns={
        "importer_code": Column(int, Check.gt(0), nullable=False, coerce=True),
        "importer_iso3": Column(str, nullable=False),
        "commodity_code": Column(str, nullable=False),
        "hs_regime": Column(str, nullable=False),
        "year": Column(int, Check.in_range(1990, 2100), nullable=False, coerce=True),
        "baseline_total_import_usd": Column(float, Check.ge(0.0), nullable=True, coerce=True),
        "active_supplier_count": Column(int, Check.ge(0), nullable=False, coerce=True),
        "candidate_pool_size": Column(int, Check.ge(0), nullable=False, coerce=True),
        "baseline_suppliers_json": Column(str, nullable=False),
        "candidate_pool_json": Column(str, nullable=False),
        "processing_version": Column(str, nullable=False),
        "config_hash": Column(str, nullable=False),
        "pipeline_run_id": Column(str, nullable=False),
    },
    unique=["importer_code", "commodity_code", "hs_regime", "year"],
    strict=False,
)

GOLD_BACKTESTING_SCHEMA = DataFrameSchema(
    columns={
        "event_name": Column(str, nullable=False),
        "window_type": Column(str, Check.isin(["baseline", "observation"]), nullable=False),
        "window_name": Column(str, nullable=False),
        "importer_code": Column(int, Check.gt(0), nullable=False, coerce=True),
        "importer_iso3": Column(str, nullable=False),
        "commodity_code": Column(str, nullable=False),
        "hs_regime": Column(str, nullable=False),
        "supplier_code": Column(int, Check.gt(0), nullable=False, coerce=True),
        "supplier_iso3": Column(str, nullable=False),
        "year": Column(int, Check.in_range(1990, 2100), nullable=False, coerce=True),
        "import_value_usd": Column(float, Check.ge(0.0), nullable=True, coerce=True),
        "share": Column(float, Check.in_range(0.0, 1.0001), nullable=True, coerce=True),
        "net_weight_kg": Column(float, Check.ge(0.0), nullable=True, coerce=True),
        "weight_share": Column(float, Check.in_range(0.0, 1.0001), nullable=True, coerce=True),
        "is_reexport_hub": Column(bool, nullable=False, coerce=True),
        "processing_version": Column(str, nullable=False),
        "config_hash": Column(str, nullable=False),
        "pipeline_run_id": Column(str, nullable=False),
    },
    unique=[
        "event_name",
        "window_type",
        "window_name",
        "importer_code",
        "commodity_code",
        "supplier_code",
        "year",
    ],
    strict=False,
)

__all__ = [
    "BRONZE_COMTRADE_SCHEMA",
    "BRONZE_WORLD_BANK_SCHEMA",
    "GOLD_BACKTESTING_SCHEMA",
    "GOLD_CONCENTRATION_SCHEMA",
    "GOLD_DEPENDENCY_SCHEMA",
    "GOLD_EXPORTERS_SCHEMA",
    "GOLD_SIMULATION_INPUTS_SCHEMA",
    "GOLD_TRENDS_SCHEMA",
    "SILVER_ECONOMIC_SCHEMA",
    "SILVER_TRADE_SCHEMA",
    "pa",
]
