"""Set historical failed execution quality scores to zero."""

from alembic import op

revision = "0003_failed_run_quality"
down_revision = "0002_source_state"
branch_labels = None
depends_on = None


def upgrade():
    op.execute("UPDATE pipeline_runs SET quality_score = 0 WHERE status = 'failed'")


def downgrade():
    op.execute("UPDATE pipeline_runs SET quality_score = 100 WHERE status = 'failed'")
