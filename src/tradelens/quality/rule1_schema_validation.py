"""Silver Quality Rule 1: Pandera schema validation on Bronze inputs."""

from typing import Any

import pandas as pd
from pandera.errors import SchemaErrors

from tradelens.common.schemas import BRONZE_COMTRADE_SCHEMA
from tradelens.quality.models import QualityRuleResult


def apply_schema_validation(
    df: pd.DataFrame,
) -> tuple[pd.DataFrame, pd.DataFrame, QualityRuleResult]:
    """Validate Bronze rows with Pandera; isolate invalid rows rather than silently dropping."""
    if df.empty:
        empty_invalid = df.copy()
        empty_invalid["validation_error"] = pd.Series(dtype="object")
        return (
            df.copy(),
            empty_invalid,
            QualityRuleResult(
                rule_id="rule_1",
                rule_name="schema_validation",
                input_rows=0,
                output_rows=0,
                rejected_rows=0,
                metrics={"schema_failures": 0},
            ),
        )

    work = df.reset_index(drop=True).copy()
    try:
        validated = BRONZE_COMTRADE_SCHEMA.validate(work, lazy=True)
        invalid_df = work.iloc[0:0].copy()
        invalid_df["validation_error"] = pd.Series(dtype="object")
        return (
            validated,
            invalid_df,
            QualityRuleResult(
                rule_id="rule_1",
                rule_name="schema_validation",
                input_rows=len(work),
                output_rows=len(validated),
                rejected_rows=0,
                metrics={"schema_failures": 0},
            ),
        )
    except SchemaErrors as exc:
        fc = exc.failure_cases
        bad_indices: dict[int, list[str]] = {}
        if fc is not None and not fc.empty and "index" in fc.columns:
            for row in fc.itertuples(index=False):
                idx = getattr(row, "index", None)
                if isinstance(idx, (int, float)) and not pd.isna(idx):
                    col = getattr(row, "column", "schema")
                    chk = getattr(row, "check", "validation_failed")
                    bad_indices.setdefault(int(idx), []).append(f"{col}:{chk}")

        if not bad_indices:
            # Whole-dataframe structural violation (e.g., missing required column)
            invalid_df = work.copy()
            invalid_df["validation_error"] = str(exc)
            valid_df = work.iloc[0:0].copy()
        else:
            bad_idx_list = sorted(i for i in bad_indices if 0 <= i < len(work))
            invalid_mask = work.index.isin(bad_idx_list)
            invalid_df = work[invalid_mask].copy()
            invalid_df["validation_error"] = [
                "; ".join(sorted(set(bad_indices[int(i)]))) for i in invalid_df.index
            ]
            valid_df = BRONZE_COMTRADE_SCHEMA.validate(work[~invalid_mask].reset_index(drop=True))

        failure_details: dict[str, Any] = {"schema_failures": len(invalid_df)}
        return (
            valid_df,
            invalid_df.reset_index(drop=True),
            QualityRuleResult(
                rule_id="rule_1",
                rule_name="schema_validation",
                input_rows=len(work),
                output_rows=len(valid_df),
                rejected_rows=len(invalid_df),
                metrics=failure_details,
            ),
        )
