"""Add Phase 4 analytics columns (rank_change, exporter discovery ranking and labels).

Revision ID: 0003_phase4_analytics_completeness
Revises: 0002_phase3_gold_completeness
Create Date: 2026-12-30
"""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op

revision: str = "0003_phase4_analytics"
down_revision: str | Sequence[str] | None = "0002_phase3_gold_completeness"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    op.add_column("supplier_metrics", sa.Column("rank_change", sa.Integer(), nullable=True))

    op.add_column(
        "global_exporter_metrics",
        sa.Column("exporter_type", sa.String(length=32), nullable=False, server_default="country"),
    )
    op.add_column(
        "global_exporter_metrics", sa.Column("exporter_rank", sa.Integer(), nullable=True)
    )
    op.add_column(
        "global_exporter_metrics",
        sa.Column("world_export_share", sa.Numeric(precision=12, scale=8), nullable=True),
    )
    op.add_column(
        "global_exporter_metrics",
        sa.Column("cumulative_world_share", sa.Numeric(precision=12, scale=8), nullable=True),
    )
    op.add_column(
        "global_exporter_metrics",
        sa.Column("is_existing_supplier", sa.Boolean(), nullable=False, server_default=sa.false()),
    )
    op.add_column(
        "global_exporter_metrics",
        sa.Column(
            "supplier_label",
            sa.String(length=32),
            nullable=False,
            server_default="potential_supplier",
        ),
    )

    op.create_check_constraint(
        "ck_gem_exp_type",
        "global_exporter_metrics",
        "exporter_type IN ('country', 'special')",
    )
    op.create_check_constraint(
        "ck_gem_exp_rank",
        "global_exporter_metrics",
        "exporter_rank IS NULL OR exporter_rank >= 1",
    )
    op.create_check_constraint(
        "ck_gem_world_share",
        "global_exporter_metrics",
        "world_export_share IS NULL OR (world_export_share >= 0 AND world_export_share <= 1.0001)",
    )
    op.create_check_constraint(
        "ck_gem_cum_share",
        "global_exporter_metrics",
        "cumulative_world_share IS NULL OR "
        "(cumulative_world_share >= 0 AND cumulative_world_share <= 1.0001)",
    )
    op.create_check_constraint(
        "ck_gem_supplier_label",
        "global_exporter_metrics",
        "supplier_label IN ('existing_supplier', 'potential_supplier', "
        "'reexport_hub', 'disrupted', 'excluded')",
    )
    op.create_index(
        "ix_gem_imp_cmd_yr_lbl",
        "global_exporter_metrics",
        ["importer_code", "commodity_code", "year", "supplier_label"],
    )


def downgrade() -> None:
    op.drop_index("ix_gem_imp_cmd_yr_lbl", table_name="global_exporter_metrics")
    op.drop_constraint("ck_gem_supplier_label", "global_exporter_metrics", type_="check")
    op.drop_constraint("ck_gem_cum_share", "global_exporter_metrics", type_="check")
    op.drop_constraint("ck_gem_world_share", "global_exporter_metrics", type_="check")
    op.drop_constraint("ck_gem_exp_rank", "global_exporter_metrics", type_="check")
    op.drop_constraint("ck_gem_exp_type", "global_exporter_metrics", type_="check")
    op.drop_column("global_exporter_metrics", "supplier_label")
    op.drop_column("global_exporter_metrics", "is_existing_supplier")
    op.drop_column("global_exporter_metrics", "cumulative_world_share")
    op.drop_column("global_exporter_metrics", "world_export_share")
    op.drop_column("global_exporter_metrics", "exporter_rank")
    op.drop_column("global_exporter_metrics", "exporter_type")
    op.drop_column("supplier_metrics", "rank_change")
