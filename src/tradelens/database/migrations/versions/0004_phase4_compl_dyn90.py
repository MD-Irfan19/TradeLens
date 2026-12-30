"""Add slice completeness counts, supplier observation_status, and in_dynamic_top90.

Revision ID: 0004_phase4_compl_dyn90
Revises: 0003_phase4_analytics
Create Date: 2026-12-30
"""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op

revision: str = "0004_phase4_compl_dyn90"
down_revision: str | Sequence[str] | None = "0003_phase4_analytics"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    op.add_column(
        "supplier_metrics",
        sa.Column(
            "observation_status", sa.String(length=24), nullable=False, server_default="active"
        ),
    )
    op.add_column(
        "supplier_metrics",
        sa.Column("missing_supplier_count", sa.Integer(), nullable=False, server_default="0"),
    )
    op.add_column(
        "supplier_metrics",
        sa.Column("reported_zero_count", sa.Integer(), nullable=False, server_default="0"),
    )

    op.drop_constraint("ck_sm_entry_exit", "supplier_metrics", type_="check")
    op.create_check_constraint(
        "ck_sm_entry_exit",
        "supplier_metrics",
        "entry_exit_flag IN ('initial', 'continuing', 'entry', 'exit', "
        "'empty_slice', 'zero_reported', 'unavailable')",
    )
    op.create_check_constraint(
        "ck_sm_obs_status",
        "supplier_metrics",
        "observation_status IN ('active', 'zero_reported', 'unavailable', 'exit', 'empty_slice')",
    )
    op.create_check_constraint(
        "ck_sm_miss_sup_nonneg", "supplier_metrics", "missing_supplier_count >= 0"
    )
    op.create_check_constraint(
        "ck_sm_zero_sup_nonneg", "supplier_metrics", "reported_zero_count >= 0"
    )

    op.add_column(
        "global_exporter_metrics",
        sa.Column("in_dynamic_top90", sa.Boolean(), nullable=False, server_default=sa.false()),
    )
    op.create_index(
        "ix_gem_imp_cmd_yr_dyn90",
        "global_exporter_metrics",
        ["importer_code", "commodity_code", "year", "in_dynamic_top90"],
    )


def downgrade() -> None:
    op.drop_index("ix_gem_imp_cmd_yr_dyn90", table_name="global_exporter_metrics")
    op.drop_column("global_exporter_metrics", "in_dynamic_top90")
    op.drop_constraint("ck_sm_zero_sup_nonneg", "supplier_metrics", type_="check")
    op.drop_constraint("ck_sm_miss_sup_nonneg", "supplier_metrics", type_="check")
    op.drop_constraint("ck_sm_obs_status", "supplier_metrics", type_="check")
    op.drop_constraint("ck_sm_entry_exit", "supplier_metrics", type_="check")
    op.create_check_constraint(
        "ck_sm_entry_exit",
        "supplier_metrics",
        "entry_exit_flag IN ('initial', 'continuing', 'entry', 'exit', 'empty_slice')",
    )
    op.drop_column("supplier_metrics", "reported_zero_count")
    op.drop_column("supplier_metrics", "missing_supplier_count")
    op.drop_column("supplier_metrics", "observation_status")
