"""Canonical M49/ISO3 entity reference builder for Rules 2, 3, and 8."""

from collections.abc import Mapping
from dataclasses import dataclass
from typing import Any

# UN Comtrade M49 special / regional aggregate codes verified in Bronze inspection.
WORLD_AGGREGATE_CODES: dict[int, tuple[str, str]] = {
    0: ("W00", "World"),
}

SPECIAL_ENTITY_CODES: dict[int, tuple[str, str, bool]] = {
    # code: (canonical_iso3, description, include_in_value_totals)
    490: ("S19", "Other Asia, nes", True),
    899: ("_X", "Areas, nes", False),
}

REGION_OR_GROUP_CODES: dict[int, tuple[str, str]] = {
    473: ("A79", "LAIA, nes"),
    527: ("O19", "Oceania, nes"),
    577: ("F19", "Other Africa, nes"),
    636: ("A79", "Rest of America, nes"),
    637: ("A59", "North America and Central America, nes"),
}

DEFAULT_REEXPORT_HUB_CODES: frozenset[int] = frozenset({344, 528, 702})


@dataclass(frozen=True, slots=True)
class CountryReferenceEntry:
    """Canonical entity definition keyed by numeric UN M49/Comtrade code."""

    country_code: int
    iso3: str
    name: str
    partner_type: str  # country | world_aggregate | region_or_group | special
    is_aggregate: bool
    is_reexport_hub: bool
    include_in_value_totals: bool


@dataclass(slots=True)
class ReferenceCatalog:
    """Unified M49 -> CountryReferenceEntry lookup and hub set."""

    entities: dict[int, CountryReferenceEntry]
    hub_codes: frozenset[int]

    def get(self, code: int | None) -> CountryReferenceEntry | None:
        if code is None:
            return None
        return self.entities.get(int(code))


def build_reference_catalog(
    reporters_cfg: Mapping[str, Any] | None = None,
    observed_rows: Any | None = None,
) -> ReferenceCatalog:
    """Construct canonical M49 reference table from config/reporters.yaml + observed data."""
    hub_codes: set[int] = set(DEFAULT_REEXPORT_HUB_CODES)
    if reporters_cfg:
        summary = reporters_cfg.get("summary", {})
        for c in summary.get("reexport_hub_codes", []):
            hub_codes.add(int(c))

    entities: dict[int, CountryReferenceEntry] = {}

    for code, (iso3, name) in WORLD_AGGREGATE_CODES.items():
        entities[code] = CountryReferenceEntry(
            country_code=code,
            iso3=iso3,
            name=name,
            partner_type="world_aggregate",
            is_aggregate=True,
            is_reexport_hub=False,
            include_in_value_totals=False,
        )

    for code, (iso3, name, inc) in SPECIAL_ENTITY_CODES.items():
        entities[code] = CountryReferenceEntry(
            country_code=code,
            iso3=iso3,
            name=name,
            partner_type="special",
            is_aggregate=False,
            is_reexport_hub=code in hub_codes,
            include_in_value_totals=inc,
        )

    for code, (iso3, name) in REGION_OR_GROUP_CODES.items():
        entities[code] = CountryReferenceEntry(
            country_code=code,
            iso3=iso3,
            name=name,
            partner_type="region_or_group",
            is_aggregate=True,
            is_reexport_hub=False,
            include_in_value_totals=False,
        )

    def _register_country(code_raw: Any, iso_raw: Any, name_raw: Any, is_hub: bool) -> None:
        if code_raw is None:
            return
        try:
            code = int(code_raw)
        except (TypeError, ValueError):
            return
        if code in entities:
            return
        iso = str(iso_raw or "").strip().upper()
        name = str(name_raw or "").strip()
        if len(iso) == 3 and iso.isalpha():
            entities[code] = CountryReferenceEntry(
                country_code=code,
                iso3=iso,
                name=name or iso,
                partner_type="country",
                is_aggregate=False,
                is_reexport_hub=is_hub or (code in hub_codes),
                include_in_value_totals=True,
            )

    if reporters_cfg:
        importers = reporters_cfg.get("importers", {})
        primary = importers.get("primary")
        if isinstance(primary, Mapping):
            _register_country(
                primary.get("reporter_code"),
                primary.get("reporter_iso3"),
                primary.get("reporter_desc"),
                bool(primary.get("is_reexport_hub", False)),
            )
        for item in importers.get("additional", []):
            if isinstance(item, Mapping):
                _register_country(
                    item.get("reporter_code"),
                    item.get("reporter_iso3"),
                    item.get("reporter_desc"),
                    bool(item.get("is_reexport_hub", False)),
                )
        for item in reporters_cfg.get("unique_selected_exporters", []):
            if isinstance(item, Mapping):
                is_hub = bool(item.get("is_reexport_hub", False))
                if is_hub and item.get("reporter_code") is not None:
                    hub_codes.add(int(item["reporter_code"]))
                _register_country(
                    item.get("reporter_code"),
                    item.get("reporter_iso3"),
                    item.get("reporter_desc"),
                    is_hub,
                )

    if observed_rows is not None and not observed_rows.empty:
        for code_col, iso_col, desc_col in (
            ("reporterCode", "reporterISO", "reporterDesc"),
            ("partnerCode", "partnerISO", "partnerDesc"),
        ):
            if code_col not in observed_rows.columns or iso_col not in observed_rows.columns:
                continue
            subset = observed_rows[
                [code_col, iso_col, *([desc_col] if desc_col in observed_rows.columns else [])]
            ].drop_duplicates(subset=[code_col])
            for row in subset.itertuples(index=False):
                _register_country(
                    row[0],
                    row[1],
                    row[2] if len(row) > 2 else row[1],
                    False,
                )

    return ReferenceCatalog(entities=entities, hub_codes=frozenset(hub_codes))
