"""Initial canonical ingestion and catalog schema (explicit Alembic DDL, no create_all).

Revision ID: 0001_initial_canonical
Revises:
Create Date: 2026-12-15
"""

from __future__ import annotations

from alembic import op
import sqlalchemy as sa
from sqlalchemy.dialects.postgresql import JSONB

revision = "0001_initial_canonical"
down_revision = None
branch_labels = None
depends_on = None

JSONType = sa.JSON().with_variant(JSONB(), "postgresql")


def _schema_name(name: str, is_sqlite: bool) -> str | None:
    return None if is_sqlite else name


def _fk(target: str, is_sqlite: bool) -> str:
    if is_sqlite and "." in target:
        return target.split(".", 1)[1]
    return target


def upgrade() -> None:
    bind = op.get_bind()
    is_sqlite = bind.dialect.name == "sqlite"
    ing = _schema_name("ingestion", is_sqlite)
    cat = _schema_name("catalog", is_sqlite)

    if not is_sqlite:
        op.execute(sa.text("CREATE SCHEMA IF NOT EXISTS ingestion"))
        op.execute(sa.text("CREATE SCHEMA IF NOT EXISTS catalog"))

    op.create_table(
        "job_sources",
        sa.Column("source_key", sa.String(128), primary_key=True),
        sa.Column("adapter", sa.String(64), nullable=False),
        sa.Column("source_kind", sa.String(32), nullable=False, server_default="ats"),
        sa.Column("enabled", sa.Boolean(), nullable=False, server_default=sa.true()),
        sa.Column("board_token", sa.String(128), nullable=True),
        sa.Column("feed_url", sa.Text(), nullable=True),
        sa.Column("company_name", sa.Text(), nullable=True),
        sa.Column("company_website", sa.Text(), nullable=True),
        sa.Column("is_aggregator", sa.Boolean(), nullable=False, server_default=sa.false()),
        sa.Column("max_pages", sa.Integer(), nullable=False, server_default="5"),
        sa.Column("timeout_seconds", sa.Float(), nullable=False, server_default="15"),
        sa.Column("min_request_interval_seconds", sa.Float(), nullable=False, server_default="0.5"),
        sa.Column("terms_status", sa.String(128), nullable=False, server_default="unreviewed"),
        sa.Column("discovered_from", sa.String(128), nullable=True),
        sa.Column("last_status", sa.String(32), nullable=True),
        sa.Column("last_fetched_count", sa.Integer(), nullable=False, server_default="0"),
        sa.Column("consecutive_zero_runs", sa.Integer(), nullable=False, server_default="0"),
        sa.Column("last_run_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("created_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("updated_at", sa.DateTime(timezone=True), nullable=False),
        schema=ing,
    )
    op.create_index("idx_job_sources_enabled_kind", "job_sources", ["enabled", "source_kind"], schema=ing)

    op.create_table(
        "ingestion_runs",
        sa.Column("run_id", sa.String(36), primary_key=True),
        sa.Column("trigger_source", sa.String(32), nullable=False, server_default="manual"),
        sa.Column("run_mode", sa.String(32), nullable=False, server_default="daily"),
        sa.Column("started_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("finished_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("status", sa.String(32), nullable=False, server_default="running"),
        sa.Column("total_fetched", sa.Integer(), nullable=False, server_default="0"),
        sa.Column("total_new", sa.Integer(), nullable=False, server_default="0"),
        sa.Column("total_changed", sa.Integer(), nullable=False, server_default="0"),
        sa.Column("total_unchanged", sa.Integer(), nullable=False, server_default="0"),
        sa.Column("total_quarantined", sa.Integer(), nullable=False, server_default="0"),
        sa.Column("total_closed", sa.Integer(), nullable=False, server_default="0"),
        sa.Column("llm_calls_used", sa.Integer(), nullable=False, server_default="0"),
        sa.Column("llm_tokens_used", sa.Integer(), nullable=False, server_default="0"),
        sa.Column("error_summary", sa.Text(), nullable=True),
        schema=ing,
    )

    op.create_table(
        "source_runs",
        sa.Column("id", sa.String(36), primary_key=True),
        sa.Column("run_id", sa.String(36), sa.ForeignKey(_fk("ingestion.ingestion_runs.run_id", is_sqlite), ondelete="CASCADE"), nullable=False),
        sa.Column("source_key", sa.String(128), nullable=False),
        sa.Column("source_kind", sa.String(32), nullable=False),
        sa.Column("started_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("finished_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("duration_ms", sa.Integer(), nullable=False, server_default="0"),
        sa.Column("status", sa.String(32), nullable=False),
        sa.Column("is_complete_snapshot", sa.Boolean(), nullable=False, server_default=sa.false()),
        sa.Column("fetched_count", sa.Integer(), nullable=False, server_default="0"),
        sa.Column("new_count", sa.Integer(), nullable=False, server_default="0"),
        sa.Column("changed_count", sa.Integer(), nullable=False, server_default="0"),
        sa.Column("unchanged_count", sa.Integer(), nullable=False, server_default="0"),
        sa.Column("quarantined_count", sa.Integer(), nullable=False, server_default="0"),
        sa.Column("closed_count", sa.Integer(), nullable=False, server_default="0"),
        sa.Column("http_status", sa.Integer(), nullable=True),
        sa.Column("error_class", sa.String(128), nullable=True),
        sa.Column("error_message", sa.Text(), nullable=True),
        schema=ing,
    )
    op.create_index("idx_source_runs_run_id", "source_runs", ["run_id"], schema=ing)
    op.create_index("idx_source_runs_source_key", "source_runs", ["source_key", "started_at"], schema=ing)

    op.create_table(
        "raw_captures",
        sa.Column("id", sa.String(36), primary_key=True),
        sa.Column("run_id", sa.String(36), sa.ForeignKey(_fk("ingestion.ingestion_runs.run_id", is_sqlite), ondelete="CASCADE"), nullable=False),
        sa.Column("source_key", sa.String(128), nullable=False),
        sa.Column("external_job_id", sa.String(256), nullable=True),
        sa.Column("canonical_url", sa.Text(), nullable=False),
        sa.Column("raw_hash", sa.String(64), nullable=False),
        sa.Column("payload", JSONType, nullable=False),
        sa.Column("fetched_at", sa.DateTime(timezone=True), nullable=False),
        schema=ing,
    )
    op.create_index("idx_raw_captures_source_hash", "raw_captures", ["source_key", "raw_hash"], schema=ing)

    op.create_table(
        "quarantine_records",
        sa.Column("id", sa.String(36), primary_key=True),
        sa.Column("run_id", sa.String(36), sa.ForeignKey(_fk("ingestion.ingestion_runs.run_id", is_sqlite), ondelete="CASCADE"), nullable=False),
        sa.Column("source_key", sa.String(128), nullable=False),
        sa.Column("external_job_id", sa.String(256), nullable=True),
        sa.Column("canonical_url", sa.Text(), nullable=True),
        sa.Column("raw_hash", sa.String(64), nullable=True),
        sa.Column("reason_code", sa.String(64), nullable=False),
        sa.Column("reason_detail", sa.Text(), nullable=True),
        sa.Column("policy_version", sa.String(64), nullable=False),
        sa.Column("payload_excerpt", JSONType, nullable=False),
        sa.Column("retry_count", sa.Integer(), nullable=False, server_default="0"),
        sa.Column("created_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("resolved_at", sa.DateTime(timezone=True), nullable=True),
        schema=ing,
    )
    op.create_index("idx_quarantine_source_created", "quarantine_records", ["source_key", "created_at"], schema=ing)

    op.create_table(
        "llm_budget_usage",
        sa.Column("period_month", sa.String(7), primary_key=True),
        sa.Column("calls_used", sa.Integer(), nullable=False, server_default="0"),
        sa.Column("tokens_used", sa.Integer(), nullable=False, server_default="0"),
        sa.Column("updated_at", sa.DateTime(timezone=True), nullable=False),
        schema=ing,
    )

    op.create_table(
        "companies",
        sa.Column("id", sa.String(36), primary_key=True),
        sa.Column("canonical_name", sa.Text(), nullable=False),
        sa.Column("normalized_name", sa.Text(), nullable=False),
        sa.Column("website_url", sa.Text(), nullable=True),
        sa.Column("normalized_domain", sa.String(255), nullable=True),
        sa.Column("description", sa.Text(), nullable=True),
        sa.Column("industry", sa.String(128), nullable=True),
        sa.Column("company_size_band", sa.String(64), nullable=True),
        sa.Column("headquarters_locations", JSONType, nullable=False),
        sa.Column("company_email", sa.String(255), nullable=True),
        sa.Column("company_phone", sa.String(64), nullable=True),
        sa.Column("merge_state", sa.String(32), nullable=False, server_default="active"),
        sa.Column("created_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("updated_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("last_verified_at", sa.DateTime(timezone=True), nullable=False),
        schema=cat,
    )
    op.create_index("idx_companies_normalized_name", "companies", ["normalized_name"], schema=cat)
    op.create_index("idx_companies_normalized_domain", "companies", ["normalized_domain"], schema=cat)

    op.create_table(
        "company_sources",
        sa.Column("id", sa.String(36), primary_key=True),
        sa.Column("company_id", sa.String(36), sa.ForeignKey(_fk("catalog.companies.id", is_sqlite), ondelete="CASCADE"), nullable=False),
        sa.Column("source_key", sa.String(128), nullable=False),
        sa.Column("external_company_id", sa.String(256), nullable=False),
        sa.Column("careers_url", sa.Text(), nullable=True),
        sa.Column("source_company_name", sa.Text(), nullable=False),
        sa.Column("source_website_url", sa.Text(), nullable=True),
        sa.Column("content_hash", sa.String(64), nullable=False),
        sa.Column("verification_state", sa.String(32), nullable=False, server_default="observed"),
        sa.Column("field_provenance", JSONType, nullable=False),
        sa.Column("first_seen_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("last_seen_at", sa.DateTime(timezone=True), nullable=False),
        sa.UniqueConstraint("source_key", "external_company_id", name="uq_company_sources_source_external"),
        schema=cat,
    )

    op.create_table(
        "jobs",
        sa.Column("id", sa.String(36), primary_key=True),
        sa.Column("company_id", sa.String(36), sa.ForeignKey(_fk("catalog.companies.id", is_sqlite), ondelete="RESTRICT"), nullable=False),
        sa.Column("current_revision_id", sa.String(36), nullable=True),
        sa.Column("active_state", sa.String(32), nullable=False, server_default="open"),
        sa.Column("was_projected_v0", sa.Boolean(), nullable=False, server_default=sa.false()),
        sa.Column("first_seen_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("last_seen_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("last_verified_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("closed_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("expiry_reason", sa.Text(), nullable=True),
        sa.Column("consecutive_missing_count", sa.Integer(), nullable=False, server_default="0"),
        sa.Column("created_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("updated_at", sa.DateTime(timezone=True), nullable=False),
        schema=cat,
    )
    op.create_index("idx_jobs_company_id", "jobs", ["company_id"], schema=cat)
    op.create_index("idx_jobs_active_state", "jobs", ["active_state", "last_verified_at"], schema=cat)

    op.create_table(
        "job_revisions",
        sa.Column("revision_id", sa.String(36), primary_key=True),
        sa.Column("job_id", sa.String(36), sa.ForeignKey(_fk("catalog.jobs.id", is_sqlite), ondelete="CASCADE"), nullable=False),
        sa.Column("content_hash", sa.String(64), nullable=False),
        sa.Column("schema_version", sa.String(32), nullable=False, server_default="canonical.v1"),
        sa.Column("title", sa.Text(), nullable=False),
        sa.Column("summary", sa.Text(), nullable=True),
        sa.Column("description_html", sa.Text(), nullable=True),
        sa.Column("description_text", sa.Text(), nullable=False),
        sa.Column("responsibilities", JSONType, nullable=False),
        sa.Column("requirements", JSONType, nullable=False),
        sa.Column("preferred_qualifications", JSONType, nullable=False),
        sa.Column("skills", JSONType, nullable=False),
        sa.Column("languages", JSONType, nullable=False),
        sa.Column("occupation_category", sa.String(64), nullable=False, server_default="uncategorized"),
        sa.Column("role_family", sa.String(128), nullable=True),
        sa.Column("specialization_tags", JSONType, nullable=False),
        sa.Column("source_category", sa.Text(), nullable=True),
        sa.Column("taxonomy_version", sa.String(32), nullable=False),
        sa.Column("is_tech_role", sa.Boolean(), nullable=False, server_default=sa.false()),
        sa.Column("experience_level", sa.String(32), nullable=True),
        sa.Column("experience_years_min", sa.Integer(), nullable=True),
        sa.Column("experience_years_max", sa.Integer(), nullable=True),
        sa.Column("employment_type", sa.String(64), nullable=True),
        sa.Column("commitment_type", sa.String(64), nullable=True),
        sa.Column("work_mode", sa.String(16), nullable=False, server_default="unknown"),
        sa.Column("work_locations", JSONType, nullable=False),
        sa.Column("allowed_work_countries", JSONType, nullable=False),
        sa.Column("allowed_work_regions", JSONType, nullable=False),
        sa.Column("excluded_countries", JSONType, nullable=False),
        sa.Column("global_remote", sa.Boolean(), nullable=False, server_default=sa.false()),
        sa.Column("location_status", sa.String(16), nullable=False, server_default="unknown"),
        sa.Column("nigeria_applicable", sa.Boolean(), nullable=False, server_default=sa.false()),
        sa.Column("africa_applicable", sa.Boolean(), nullable=False, server_default=sa.false()),
        sa.Column("emea_applicable", sa.Boolean(), nullable=False, server_default=sa.false()),
        sa.Column("visa_or_authorization_required", sa.Boolean(), nullable=True),
        sa.Column("sponsorship_available", sa.Boolean(), nullable=True),
        sa.Column("relocation_supported", sa.Boolean(), nullable=True),
        sa.Column("salary_min", sa.Numeric(14, 2), nullable=True),
        sa.Column("salary_max", sa.Numeric(14, 2), nullable=True),
        sa.Column("salary_currency", sa.String(8), nullable=True),
        sa.Column("salary_period", sa.String(16), nullable=True),
        sa.Column("salary_display", sa.Text(), nullable=True),
        sa.Column("application_deadline", sa.String(64), nullable=True),
        sa.Column("working_hours", sa.String(128), nullable=True),
        sa.Column("timezone", sa.String(128), nullable=True),
        sa.Column("benefits", JSONType, nullable=False),
        sa.Column("field_provenance", JSONType, nullable=False),
        sa.Column("extraction_method", sa.String(32), nullable=False, server_default="deterministic"),
        sa.Column("model_id", sa.String(64), nullable=True),
        sa.Column("prompt_schema_version", sa.String(64), nullable=True),
        sa.Column("created_at", sa.DateTime(timezone=True), nullable=False),
        schema=cat,
    )
    op.create_index("idx_job_revisions_job_id", "job_revisions", ["job_id", "created_at"], schema=cat)
    op.create_index("idx_job_revisions_nigeria", "job_revisions", ["nigeria_applicable", "africa_applicable", "global_remote"], schema=cat)
    if not is_sqlite:
        op.create_foreign_key(
            "fk_jobs_current_revision",
            "jobs",
            "job_revisions",
            ["current_revision_id"],
            ["revision_id"],
            source_schema=cat,
            referent_schema=cat,
            ondelete="SET NULL",
        )
        op.create_index("idx_job_revisions_countries_gin", "job_revisions", ["allowed_work_countries"], schema=cat, postgresql_using="gin")
        op.create_index("idx_job_revisions_regions_gin", "job_revisions", ["allowed_work_regions"], schema=cat, postgresql_using="gin")

    op.create_table(
        "job_source_listings",
        sa.Column("id", sa.String(36), primary_key=True),
        sa.Column("job_id", sa.String(36), sa.ForeignKey(_fk("catalog.jobs.id", is_sqlite), ondelete="CASCADE"), nullable=False),
        sa.Column("source_key", sa.String(128), nullable=False),
        sa.Column("external_job_id", sa.String(256), nullable=True),
        sa.Column("canonical_source_job_url", sa.Text(), nullable=False),
        sa.Column("private_application_url", sa.Text(), nullable=False),
        sa.Column("aggregator_employer_name", sa.Text(), nullable=True),
        sa.Column("is_aggregator", sa.Boolean(), nullable=False, server_default=sa.false()),
        sa.Column("verified_on_ats", sa.Boolean(), nullable=False, server_default=sa.false()),
        sa.Column("etag", sa.String(256), nullable=True),
        sa.Column("source_posted_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("source_updated_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("raw_content_hash", sa.String(64), nullable=False),
        sa.Column("source_status", sa.String(32), nullable=False, server_default="open"),
        sa.Column("last_run_id", sa.String(36), sa.ForeignKey(_fk("ingestion.ingestion_runs.run_id", is_sqlite), ondelete="SET NULL"), nullable=True),
        sa.Column("first_seen_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("last_seen_at", sa.DateTime(timezone=True), nullable=False),
        sa.UniqueConstraint("source_key", "canonical_source_job_url", name="uq_source_canonical_url"),
        schema=cat,
    )
    op.create_index(
        "uq_job_source_listings_ext_id",
        "job_source_listings",
        ["source_key", "external_job_id"],
        unique=True,
        schema=cat,
        postgresql_where=sa.text("external_job_id IS NOT NULL"),
        sqlite_where=sa.text("external_job_id IS NOT NULL"),
    )
    op.create_index("idx_job_source_listings_job_id", "job_source_listings", ["job_id"], schema=cat)
    op.create_index("idx_job_source_listings_source_key", "job_source_listings", ["source_key", "source_status"], schema=cat)

    op.create_table(
        "duplicate_candidates",
        sa.Column("id", sa.String(36), primary_key=True),
        sa.Column("job_a_id", sa.String(36), sa.ForeignKey(_fk("catalog.jobs.id", is_sqlite), ondelete="CASCADE"), nullable=False),
        sa.Column("job_b_id", sa.String(36), sa.ForeignKey(_fk("catalog.jobs.id", is_sqlite), ondelete="CASCADE"), nullable=False),
        sa.Column("match_reason", sa.String(64), nullable=False),
        sa.Column("similarity_score", sa.Float(), nullable=False),
        sa.Column("status", sa.String(32), nullable=False, server_default="pending_review"),
        sa.Column("created_at", sa.DateTime(timezone=True), nullable=False),
        sa.UniqueConstraint("job_a_id", "job_b_id", name="uq_duplicate_pair"),
        schema=cat,
    )

    op.create_table(
        "projection_outbox",
        sa.Column("id", sa.String(36), primary_key=True),
        sa.Column("job_id", sa.String(36), sa.ForeignKey(_fk("catalog.jobs.id", is_sqlite), ondelete="CASCADE"), nullable=False),
        sa.Column("revision_id", sa.String(36), sa.ForeignKey(_fk("catalog.job_revisions.revision_id", is_sqlite), ondelete="SET NULL"), nullable=True),
        sa.Column("target", sa.String(64), nullable=False, server_default="supabase_v0"),
        sa.Column("schema_version", sa.String(32), nullable=False, server_default="v0.1"),
        sa.Column("operation", sa.String(32), nullable=False),
        sa.Column("idempotency_key", sa.String(256), nullable=False, unique=True),
        sa.Column("payload", JSONType, nullable=False),
        sa.Column("status", sa.String(32), nullable=False, server_default="pending"),
        sa.Column("attempts", sa.Integer(), nullable=False, server_default="0"),
        sa.Column("last_error", sa.Text(), nullable=True),
        sa.Column("created_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("published_at", sa.DateTime(timezone=True), nullable=True),
        schema=ing,
    )
    op.create_index("idx_projection_outbox_pending", "projection_outbox", ["target", "status", "created_at"], schema=ing)


def downgrade() -> None:
    bind = op.get_bind()
    is_sqlite = bind.dialect.name == "sqlite"
    ing = _schema_name("ingestion", is_sqlite)
    cat = _schema_name("catalog", is_sqlite)

    op.drop_table("projection_outbox", schema=ing)
    op.drop_table("duplicate_candidates", schema=cat)
    op.drop_table("job_source_listings", schema=cat)
    if not is_sqlite:
        op.drop_constraint("fk_jobs_current_revision", "jobs", schema=cat, type_="foreignkey")
    op.drop_table("job_revisions", schema=cat)
    op.drop_table("jobs", schema=cat)
    op.drop_table("company_sources", schema=cat)
    op.drop_table("companies", schema=cat)
    op.drop_table("llm_budget_usage", schema=ing)
    op.drop_table("quarantine_records", schema=ing)
    op.drop_table("raw_captures", schema=ing)
    op.drop_table("source_runs", schema=ing)
    op.drop_table("ingestion_runs", schema=ing)
    op.drop_table("job_sources", schema=ing)
