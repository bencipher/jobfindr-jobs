"""Direct V0 reads and private feedback. Never discard queued data silently."""
from alembic import op
import sqlalchemy as sa
from sqlalchemy.dialects.postgresql import JSONB

revision = "0003_direct_catalog"
down_revision = "0002_apply_grants"
branch_labels = depends_on = None


def require_empty(name, schema):
    # Names are fixed migration constants. Keep offline PostgreSQL scripts guarded too.
    if schema:
        op.execute(f"LOCK TABLE {schema}.{name} IN ACCESS EXCLUSIVE MODE NOWAIT")
        op.execute(f"""DO $$ BEGIN
          IF EXISTS (SELECT 1 FROM {schema}.{name}) THEN
            RAISE EXCEPTION 'Expected empty {schema}.{name}';
          END IF;
        END $$""")
        return
    if op.get_context().as_sql:
        raise RuntimeError("Use online SQLite migrations")
    table = sa.table(name, schema=schema)
    if op.get_bind().scalar(sa.select(sa.literal(1)).select_from(table).limit(1)):
        raise RuntimeError(f"Archive {name} before continuing")


def upgrade():
    pg = op.get_context().dialect.name == "postgresql"
    ing, cat, access = ("ingestion", "catalog", "job_access") if pg else (None, None, None)
    require_empty("job_revisions", cat)
    require_empty("projection_outbox", ing)
    op.drop_table("projection_outbox", schema=ing)
    op.drop_column("jobs", "was_projected_v0", schema=cat)
    op.add_column("job_revisions", sa.Column("v0_eligible", sa.Boolean(), nullable=False,
                                             server_default=sa.false()), schema=cat)
    op.add_column("job_revisions", sa.Column("deadline_at", sa.DateTime(timezone=True)), schema=cat)
    op.create_index("ix_v0_job_page", "jobs", ["active_state", "created_at", "id"], schema=cat)
    op.create_index("ix_v0_listing", "job_source_listings", ["job_id", "source_status", "last_seen_at"], schema=cat)
    op.create_table("feedback",
        sa.Column("issue_url", sa.Text, primary_key=True),
        sa.Column("comments_url", sa.Text, nullable=False),
        sa.Column("issue_status", sa.Text, nullable=False),
        sa.Column("issue_title", sa.Text, nullable=False),
        sa.Column("user_full_name", sa.Text),
        sa.Column("user_feedback_email", sa.Text),
        sa.Column("user_phone", sa.Text),
        sa.Column("created_at", sa.DateTime(timezone=True), nullable=False, server_default=sa.func.now()),
        schema=access)


def downgrade():
    is_sqlite = op.get_context().dialect.name == "sqlite"
    ing, cat, access = (None, None, None) if is_sqlite else ("ingestion", "catalog", "job_access")
    require_empty("job_revisions", cat)
    require_empty("feedback", access)
    op.drop_table("feedback", schema=access)
    op.drop_index("ix_v0_listing", table_name="job_source_listings", schema=cat)
    op.drop_index("ix_v0_job_page", table_name="jobs", schema=cat)
    op.drop_column("job_revisions", "deadline_at", schema=cat)
    op.drop_column("job_revisions", "v0_eligible", schema=cat)
    op.add_column("jobs", sa.Column("was_projected_v0", sa.Boolean(), nullable=False,
                                    server_default=sa.false()), schema=cat)
    op.create_table(
        "projection_outbox",
        sa.Column("id", sa.String(36), primary_key=True),
        sa.Column("job_id", sa.String(36), sa.ForeignKey(("jobs.id" if is_sqlite else "catalog.jobs.id"), ondelete="CASCADE"), nullable=False),
        sa.Column("revision_id", sa.String(36), sa.ForeignKey(("job_revisions.revision_id" if is_sqlite else "catalog.job_revisions.revision_id"), ondelete="SET NULL"), nullable=True),
        sa.Column("target", sa.String(64), nullable=False, server_default="supabase_v0"),
        sa.Column("schema_version", sa.String(32), nullable=False, server_default="v0.1"),
        sa.Column("operation", sa.String(32), nullable=False),
        sa.Column("idempotency_key", sa.String(256), nullable=False, unique=True),
        sa.Column("payload", sa.JSON() if is_sqlite else JSONB(), nullable=False),
        sa.Column("status", sa.String(32), nullable=False, server_default="pending"),
        sa.Column("attempts", sa.Integer(), nullable=False, server_default="0"),
        sa.Column("last_error", sa.Text(), nullable=True),
        sa.Column("created_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("published_at", sa.DateTime(timezone=True), nullable=True),
        schema=ing,
    )
    op.create_index("idx_projection_outbox_pending", "projection_outbox", ["target", "status", "created_at"], schema=ing)


    op.create_index("ix_projection_job_revision", "projection_outbox", ["job_id", "revision_id"], schema=ing)
