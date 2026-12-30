"""Add empty-slice concentration support and backtest_inputs persistence.

Revision ID: 0002_phase3_gold_completeness
Revises: 0001_initial_phase3_schema
Create Date: 2026-12-30
"""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op

revision: str = "0002_phase3_gold_completeness"
down_revision: str | Sequence[str] | None = "0001_initial_phase3_schema"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    op.alter_column("supplier_metrics", "supplier_code", existing_type=sa.Integer(), nullable=True)
    op.alter_column(
        "supplier_metrics", "supplier_type", existing_type=sa.String(length=32), nullable=True
    )
    op.drop_constraint("ck_sm_entry_exit", "supplier_metrics", type_="check")
    op.create_check_constraint(
        "ck_sm_entry_exit",
        "supplier_metrics",
        "entry_exit_flag IN ('initial', 'continuing', 'entry', 'exit', 'empty_slice')",
    )
    op.create_index(
        "uq_sm_empty_slice",
        "supplier_metrics",
        ["importer_code", "commodity_code", "hs_regime", "year"],
        unique=True,
        postgresql_where=sa.text("supplier_code IS NULL"),
    )

    op.create_table(
        "backtest_inputs",
        sa.Column("id", sa.Integer(), primary_key=True, autoincrement=True),
        sa.Column("event_name", sa.String(length=64), nullable=False),
        sa.Column("window_type", sa.String(length=16), nullable=False),
        sa.Column("window_name", sa.String(length=32), nullable=False),
        sa.Column(
            "importer_code", sa.Integer(), sa.ForeignKey("countries.country_code"), nullable=False
        ),
        sa.Column(
            "commodity_code",
            sa.String(length=16),
            sa.ForeignKey("commodities.commodity_code"),
            nullable=False,
        ),
        sa.Column("hs_regime", sa.String(length=64), nullable=False),
        sa.Column(
            "supplier_code", sa.Integer(), sa.ForeignKey("countries.country_code"), nullable=False
        ),
        sa.Column("year", sa.Integer(), nullable=False),
        sa.Column("import_value_usd", sa.Numeric(precision=20, scale=4), nullable=True),
        sa.Column("share", sa.Numeric(precision=12, scale=8), nullable=True),
        sa.Column("net_weight_kg", sa.Numeric(precision=20, scale=4), nullable=True),
        sa.Column("weight_share", sa.Numeric(precision=12, scale=8), nullable=True),
        sa.Column("is_reexport_hub", sa.Boolean(), nullable=False, server_default=sa.false()),
        sa.Column("processing_version", sa.String(length=32), nullable=False),
        sa.Column("config_hash", sa.String(length=64), nullable=False),
        sa.Column(
            "pipeline_run_id",
            sa.String(length=128),
            sa.ForeignKey("pipeline_runs.pipeline_run_id"),
            nullable=False,
        ),
        sa.UniqueConstraint(
            "event_name",
            "window_type",
            "window_name",
            "importer_code",
            "commodity_code",
            "supplier_code",
            "year",
            name="uq_backtest_inputs_key",
        ),
        sa.CheckConstraint("window_type IN ('baseline', 'observation')", name="ck_bi_window_type"),
        sa.CheckConstraint("share IS NULL OR (share >= 0 AND share <= 1.0001)", name="ck_bi_share"),
        sa.CheckConstraint(
            "weight_share IS NULL OR (weight_share >= 0 AND weight_share <= 1.0001)",
            name="ck_bi_weight_share",
        ),
        sa.CheckConstraint(
            "import_value_usd IS NULL OR import_value_usd >= 0", name="ck_bi_val_nonneg"
        ),
        sa.CheckConstraint("net_weight_kg IS NULL OR net_weight_kg >= 0", name="ck_bi_wgt_nonneg"),
    )
    op.create_index("ix_backtest_inputs_event_name", "backtest_inputs", ["event_name"])
    op.create_index("ix_backtest_inputs_importer_code", "backtest_inputs", ["importer_code"])
    op.create_index("ix_backtest_inputs_commodity_code", "backtest_inputs", ["commodity_code"])
    op.create_index("ix_backtest_inputs_supplier_code", "backtest_inputs", ["supplier_code"])
    op.create_index(
        "ix_bi_event_window_cmd",
        "backtest_inputs",
        ["event_name", "window_type", "window_name", "commodity_code"],
    )


def downgrade() -> None:
    op.drop_table("backtest_inputs")
    op.drop_index("uq_sm_empty_slice", table_name="supplier_metrics")
    op.drop_constraint("ck_sm_entry_exit", "supplier_metrics", type_="check")
    op.create_check_constraint(
        "ck_sm_entry_exit",
        "supplier_metrics",
        "entry_exit_flag IN ('initial', 'continuing', 'entry', 'exit')",
    )
    op.alter_column(
        "supplier_metrics", "supplier_type", existing_type=sa.String(length=32), nullable=False
    )
    op.alter_column("supplier_metrics", "supplier_code", existing_type=sa.Integer(), nullable=False)
