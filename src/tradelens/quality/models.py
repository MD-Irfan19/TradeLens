"""Shared data structures and flag helpers for Silver quality rules."""

from dataclasses import dataclass, field
from typing import Any

import pandas as pd

SILVER_PROCESSING_VERSION = "0.3.0"
DEFAULT_MIRROR_DISCREPANCY_THRESHOLD = 0.25


def ensure_dq_flags_column(df: pd.DataFrame) -> pd.DataFrame:
    """Ensure df['dq_flags'] contains independent Python list[str] per row."""
    out = df.copy()
    if "dq_flags" not in out.columns:
        out["dq_flags"] = [[] for _ in range(len(out))]
    else:
        out["dq_flags"] = [list(v) if isinstance(v, (list, tuple)) else [] for v in out["dq_flags"]]
    return out


def add_dq_flag(df: pd.DataFrame, mask: pd.Series, flag: str) -> pd.DataFrame:
    """Append flag monotonically (deduplicated) to every row matched by boolean mask."""
    out = ensure_dq_flags_column(df)
    matched = mask.to_numpy(dtype=bool)
    if not matched.any():
        return out
    flags_col = out["dq_flags"].tolist()
    for pos, is_hit in enumerate(matched):
        if is_hit and flag not in flags_col[pos]:
            flags_col[pos] = [*flags_col[pos], flag]
    out["dq_flags"] = flags_col
    return out


@dataclass(slots=True)
class QualityRuleResult:
    """Standardized output produced by each independent Silver quality rule."""

    rule_id: str
    rule_name: str
    input_rows: int
    output_rows: int
    flagged_rows: int = 0
    rejected_rows: int = 0
    layer: str = "silver"
    metrics: dict[str, Any] = field(default_factory=dict)
