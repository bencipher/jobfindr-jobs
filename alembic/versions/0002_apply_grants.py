"""Short-lived, single-use V0 navigation grants, separate from the ETL catalog."""
from alembic import op
import sqlalchemy as sa

revision = "0002_apply_grants"
down_revision = "0001_initial_canonical"
branch_labels = depends_on = None


def _schema():
    return "job_access" if op.get_context().dialect.name == "postgresql" else None


def upgrade():
    schema = _schema()
    if schema:
        op.execute(sa.schema.CreateSchema(schema))
    op.create_index("ix_projection_job_revision", "projection_outbox", ["job_id", "revision_id"],
                    schema="ingestion" if schema else None)
    op.create_table(
        "apply_grants",
        sa.Column("digest", sa.String(64), primary_key=True),
        sa.Column("job_id", sa.String(36), nullable=False),
        sa.Column("revision_id", sa.String(36), nullable=False),
        sa.Column("expires_at", sa.DateTime(timezone=True), nullable=False),
        schema=schema,
    )
    op.create_index("ix_apply_expiry", "apply_grants", ["expires_at"], schema=schema)


def downgrade():
    schema = _schema()
    op.drop_index("ix_projection_job_revision", table_name="projection_outbox",
                  schema="ingestion" if schema else None)
    op.drop_table("apply_grants", schema=schema)
    if schema:
        op.execute(sa.schema.DropSchema(schema))
