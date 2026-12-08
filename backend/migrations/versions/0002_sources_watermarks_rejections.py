"""Add configurable source, watermark, persisted reject and run audit metadata."""

from alembic import op
from sqlalchemy import Boolean, Column, Date, Float, Integer, String, inspect
from app.db.session import Base
from app.models import warehouse  # noqa: F401

revision = "0002_source_state"
down_revision = "0001_initial"
branch_labels = None
depends_on = None


def upgrade():
    bind = op.get_bind()
    columns = {column["name"] for column in inspect(bind).get_columns("pipeline_runs")}
    additions = [
        ("fetched", Integer(), False, "0"),
        ("source_id", String(80), True, None),
        ("batch_id", String(36), True, None),
        ("is_backfill", Boolean(), False, "0"),
        ("backfill_start", Date(), True, None),
        ("backfill_end", Date(), True, None),
        ("watermark_before", String(80), True, None),
        ("watermark_after", String(80), True, None),
        ("duration_seconds", Float(), True, None),
    ]
    for name, type_, nullable, default in additions:
        if name not in columns:
            op.add_column(
                "pipeline_runs",
                Column(name, type_, nullable=nullable, server_default=default),
            )
    Base.metadata.create_all(bind=bind)
    indexes = {index["name"] for index in inspect(bind).get_indexes("pipeline_runs")}
    for name, column in (
        ("ix_pipeline_runs_source_id", "source_id"),
        ("ix_pipeline_runs_batch_id", "batch_id"),
    ):
        if name not in indexes:
            op.create_index(name, "pipeline_runs", [column])


def downgrade():
    bind = op.get_bind()
    for name in ("rejected_records", "source_watermarks", "data_sources"):
        Base.metadata.tables[name].drop(bind=bind, checkfirst=True)
    indexes = {index["name"] for index in inspect(bind).get_indexes("pipeline_runs")}
    for name in ("ix_pipeline_runs_source_id", "ix_pipeline_runs_batch_id"):
        if name in indexes:
            op.drop_index(name, table_name="pipeline_runs")
    with op.batch_alter_table("pipeline_runs") as batch:
        for name in (
            "duration_seconds",
            "watermark_after",
            "watermark_before",
            "backfill_end",
            "backfill_start",
            "is_backfill",
            "batch_id",
            "source_id",
            "fetched",
        ):
            if name in {
                column["name"] for column in inspect(bind).get_columns("pipeline_runs")
            }:
                batch.drop_column(name)
