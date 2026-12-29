"""Pydantic v2 configuration loading and validation for Phase 2 ingestion."""

from pathlib import Path
from typing import Any, Literal

import yaml
from pydantic import BaseModel, ConfigDict, Field, ValidationError, field_validator, model_validator

from tradelens.common.exceptions import IngestionConfigError

ComtradePattern = Literal["global_exporter_world", "exporter_to_importer", "importer_bilateral"]


class ConfigReferences(BaseModel):
    """Paths to authoritative Phase 1 YAML registries."""

    model_config = ConfigDict(extra="forbid")

    reporters: Path = Path("config/reporters.yaml")
    commodities: Path = Path("config/commodities.yaml")
    hs_mappings: Path = Path("config/hs_mappings.yaml")


class IngestionScopeConfig(BaseModel):
    """Year, importer, and commodity scope overrides."""

    model_config = ConfigDict(extra="forbid")

    years: list[int] = Field(min_length=1)
    importers: list[str] | None = None
    commodities: list[str] | None = None

    @field_validator("years")
    @classmethod
    def _validate_years(cls, value: list[int]) -> list[int]:
        deduped: list[int] = []
        for year in value:
            if year < 1990 or year > 2100:
                raise ValueError(f"Invalid reporting year: {year}")
            if year not in deduped:
                deduped.append(year)
        return sorted(deduped)

    @field_validator("importers")
    @classmethod
    def _normalize_importers(cls, value: list[str] | None) -> list[str] | None:
        if value is None:
            return None
        cleaned = [item.strip().upper() for item in value if item.strip()]
        if not cleaned:
            raise ValueError("importers override must not be empty when specified")
        return list(dict.fromkeys(cleaned))

    @field_validator("commodities")
    @classmethod
    def _normalize_commodities(cls, value: list[str] | None) -> list[str] | None:
        if value is None:
            return None
        cleaned = [str(item).strip() for item in value if str(item).strip()]
        if not cleaned:
            raise ValueError("commodities override must not be empty when specified")
        return list(dict.fromkeys(cleaned))


class ComtradeSourceConfig(BaseModel):
    """UN Comtrade source settings adhering to verified Phase 1 safety bounds."""

    model_config = ConfigDict(extra="forbid")

    enabled: bool = True
    endpoint_url: str = "https://comtradeapi.un.org/data/v1/get/C/A/HS"
    request_patterns: list[ComtradePattern] = Field(
        default_factory=lambda: [
            "global_exporter_world",
            "exporter_to_importer",
            "importer_bilateral",
        ],
        min_length=1,
    )
    customs_code: str = "C00"
    mot_code: int = 0
    partner2_code: int = 0
    include_desc: bool = True
    max_records: int = 500
    max_pages: int = 1
    fail_on_truncation: bool = True
    rate_limit_seconds: float = 1.0
    daily_call_limit: int = 450
    max_retries: int = 3
    timeout_seconds: float = 30.0

    @field_validator("max_records")
    @classmethod
    def _validate_max_records(cls, value: int) -> int:
        if value <= 0 or value > 500:
            raise ValueError(
                "max_records must be in 1..500 because Comtrade /C/A/HS ignores offset pagination"
            )
        return value

    @field_validator("max_pages")
    @classmethod
    def _validate_max_pages(cls, value: int) -> int:
        if value != 1:
            raise ValueError(
                "max_pages must be 1 for Comtrade /C/A/HS until offset pagination is supported"
            )
        return value

    @field_validator("rate_limit_seconds")
    @classmethod
    def _validate_rate_limit(cls, value: float) -> float:
        if value < 1.0:
            raise ValueError("Comtrade free-tier policy requires rate_limit_seconds >= 1.0")
        return value

    @field_validator("daily_call_limit")
    @classmethod
    def _validate_daily_limit(cls, value: int) -> int:
        if value <= 0 or value > 450:
            raise ValueError("daily_call_limit must be in 1..450 (safety ceiling below 500/day)")
        return value

    @field_validator("max_retries")
    @classmethod
    def _validate_retries(cls, value: int) -> int:
        if value < 0 or value > 10:
            raise ValueError("max_retries must be between 0 and 10")
        return value


class WorldBankSourceConfig(BaseModel):
    """World Bank v2 supplementary indicator source settings."""

    model_config = ConfigDict(extra="forbid")

    enabled: bool = True
    base_url: str = "https://api.worldbank.org/v2"
    indicators: list[str] = Field(min_length=1)
    per_page: int = 1000
    max_pages: int = 10
    rate_limit_seconds: float = 0.5
    max_retries: int = 3
    timeout_seconds: float = 30.0
    exclude_entity_types: list[str] = Field(default_factory=lambda: ["statistical_territory"])
    batch_size: int = 75

    @field_validator("per_page", "max_pages", "batch_size")
    @classmethod
    def _positive_int(cls, value: int) -> int:
        if value <= 0:
            raise ValueError("Value must be positive")
        return value

    @field_validator("rate_limit_seconds")
    @classmethod
    def _non_negative_rate(cls, value: float) -> float:
        if value < 0:
            raise ValueError("rate_limit_seconds must be non-negative")
        return value


class SourcesConfig(BaseModel):
    """Configured data sources."""

    model_config = ConfigDict(extra="forbid")

    comtrade: ComtradeSourceConfig
    world_bank: WorldBankSourceConfig


class StorageConfig(BaseModel):
    """Relative paths under DATA_ROOT for Bronze archives, checkpoints, and run summaries."""

    model_config = ConfigDict(extra="forbid")

    comtrade_bronze_subdir: Path = Path("bronze/comtrade")
    world_bank_bronze_subdir: Path = Path("bronze/world_bank")
    checkpoint_path: Path = Path("cache/ingestion_checkpoints.json")
    lock_path: Path = Path("cache/ingestion.lock")
    call_state_path: Path = Path("cache/comtrade_daily_calls.json")
    summaries_dir: Path = Path("cache/ingestion_runs")


class IngestionConfig(BaseModel):
    """Top-level validated ingestion configuration."""

    model_config = ConfigDict(extra="forbid")

    version: str
    phase: str
    references: ConfigReferences
    scope: IngestionScopeConfig
    sources: SourcesConfig
    storage: StorageConfig

    @model_validator(mode="after")
    def _at_least_one_source_enabled(self) -> "IngestionConfig":
        if not self.sources.comtrade.enabled and not self.sources.world_bank.enabled:
            raise ValueError("At least one source (comtrade or world_bank) must be enabled")
        return self


class LoadedIngestionContext(BaseModel):
    """Validated ingestion config paired with resolved reporter, commodity, and HS registries."""

    model_config = ConfigDict(arbitrary_types_allowed=True)

    config: IngestionConfig
    importers: list[dict[str, Any]]
    commodity_codes: list[str]
    sovereign_iso3_codes: list[str]
    reporters_raw: dict[str, Any]
    commodities_raw: dict[str, Any]
    hs_mappings_raw: dict[str, Any]


def _load_yaml_dict(path: Path) -> dict[str, Any]:
    if not path.is_file():
        raise IngestionConfigError(f"Required configuration file not found: {path}")
    try:
        loaded = yaml.safe_load(path.read_text(encoding="utf-8"))
    except (OSError, yaml.YAMLError) as exc:
        raise IngestionConfigError(f"Failed to parse YAML at {path}: {exc}") from exc
    if not isinstance(loaded, dict):
        raise IngestionConfigError(f"Expected YAML mapping in {path}, got {type(loaded).__name__}")
    return loaded


def load_ingestion_context(
    config_path: Path = Path("config/ingestion.yaml"),
    *,
    repo_root: Path | None = None,
) -> LoadedIngestionContext:
    """Load and cross-validate ingestion.yaml against reporters, commodities, and hs_mappings."""
    base_dir = repo_root or Path(".")
    resolved_cfg_path = config_path if config_path.is_absolute() else base_dir / config_path
    raw_cfg = _load_yaml_dict(resolved_cfg_path)

    try:
        cfg = IngestionConfig.model_validate(raw_cfg)
    except ValidationError as exc:
        raise IngestionConfigError(
            f"Invalid ingestion config in {resolved_cfg_path}: {exc}"
        ) from exc

    rep_path = (
        cfg.references.reporters
        if cfg.references.reporters.is_absolute()
        else base_dir / cfg.references.reporters
    )
    cmd_path = (
        cfg.references.commodities
        if cfg.references.commodities.is_absolute()
        else base_dir / cfg.references.commodities
    )
    hs_path = (
        cfg.references.hs_mappings
        if cfg.references.hs_mappings.is_absolute()
        else base_dir / cfg.references.hs_mappings
    )

    reporters_raw = _load_yaml_dict(rep_path)
    commodities_raw = _load_yaml_dict(cmd_path)
    hs_mappings_raw = _load_yaml_dict(hs_path)

    # Validate commodities against commodities.yaml + hs_mappings.yaml
    registered_commodities = [
        str(item["code"]) for item in commodities_raw.get("commodities", []) if "code" in item
    ]
    if not registered_commodities:
        raise IngestionConfigError(f"No commodities defined in {cmd_path}")
    hs_commodity_keys = set(str(k) for k in hs_mappings_raw.get("commodities", {}))
    missing_hs = set(registered_commodities) - hs_commodity_keys
    if missing_hs:
        raise IngestionConfigError(f"Commodities {sorted(missing_hs)} missing from {hs_path}")

    if cfg.scope.commodities is None:
        commodity_codes = registered_commodities
    else:
        unknown_cmds = set(cfg.scope.commodities) - set(registered_commodities)
        if unknown_cmds:
            raise IngestionConfigError(
                f"Unknown commodities in scope override: {sorted(unknown_cmds)}"
            )
        commodity_codes = cfg.scope.commodities

    # Validate importers against reporters.yaml
    importers_block = reporters_raw.get("importers", {})
    all_importers: list[dict[str, Any]] = []
    if isinstance(importers_block.get("primary"), dict):
        all_importers.append(importers_block["primary"])
    for entry in importers_block.get("additional", []):
        if isinstance(entry, dict):
            all_importers.append(entry)
    if not all_importers:
        raise IngestionConfigError(f"No importers defined in {rep_path}")

    importers_by_iso3 = {
        str(item["reporter_iso3"]).upper(): item
        for item in all_importers
        if "reporter_iso3" in item and "reporter_code" in item
    }
    if cfg.scope.importers is None:
        selected_importers = all_importers
    else:
        unknown_imps = set(cfg.scope.importers) - set(importers_by_iso3)
        if unknown_imps:
            raise IngestionConfigError(
                f"Unknown importers in scope override: {sorted(unknown_imps)}"
            )
        selected_importers = [importers_by_iso3[iso] for iso in cfg.scope.importers]

    # Collect sovereign ISO3 countries for World Bank (excluding statistical territories)
    excluded_types = set(cfg.sources.world_bank.exclude_entity_types)
    iso3_set: set[str] = set()
    for imp in selected_importers:
        if imp.get("entity_type", "country") not in excluded_types:
            iso3 = str(imp.get("reporter_iso3", "")).strip().upper()
            if iso3:
                iso3_set.add(iso3)
    for exp in reporters_raw.get("unique_selected_exporters", []):
        if isinstance(exp, dict) and exp.get("entity_type", "country") not in excluded_types:
            iso3 = str(exp.get("reporter_iso3", "")).strip().upper()
            if iso3:
                iso3_set.add(iso3)

    return LoadedIngestionContext(
        config=cfg,
        importers=selected_importers,
        commodity_codes=commodity_codes,
        sovereign_iso3_codes=sorted(iso3_set),
        reporters_raw=reporters_raw,
        commodities_raw=commodities_raw,
        hs_mappings_raw=hs_mappings_raw,
    )
