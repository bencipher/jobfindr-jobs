"""SQLAlchemy 2.0 ORM models for Jobfindr's canonical `ingestion` and `catalog` schemas.

Single schema definition shared by PostgreSQL (`ingestion` & `catalog` schemas)
and SQLite (via `schema_translate_map={"ingestion": None, "catalog": None}`).
"""

from __future__ import annotations

import uuid
from datetime import datetime, timezone
from typing import Any, Dict, List, Optional

from sqlalchemy import (
    Boolean,
    DateTime,
    Float,
    ForeignKey,
    Index,
    Integer,
    JSON,
    Numeric,
    String,
    Text,
    UniqueConstraint,
    text,
)
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column


def utc_now() -> datetime:
    return datetime.now(timezone.utc)


def _uuid_str() -> str:
    return str(uuid.uuid4())


JSONType = JSON().with_variant(JSONB(), "postgresql")


class Base(DeclarativeBase):
    """Shared SQLAlchemy declarative base."""


# ---------------------------------------------------------------------------
# Schema: ingestion
# ---------------------------------------------------------------------------


class JobSourceORM(Base):
    """Curated feed registry and live-verified discovered employer ATS boards."""

    __tablename__ = "job_sources"
    __table_args__ = (
        Index("idx_job_sources_enabled_kind", "enabled", "source_kind"),
        {"schema": "ingestion"},
    )

    source_key: Mapped[str] = mapped_column(String(128), primary_key=True)
    adapter: Mapped[str] = mapped_column(String(64), nullable=False)
    source_kind: Mapped[str] = mapped_column(String(32), nullable=False, default="ats")
    enabled: Mapped[bool] = mapped_column(Boolean, nullable=False, default=True)
    board_token: Mapped[Optional[str]] = mapped_column(String(128), nullable=True)
    feed_url: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    company_name: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    company_website: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    is_aggregator: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False)
    max_pages: Mapped[int] = mapped_column(Integer, nullable=False, default=5)
    timeout_seconds: Mapped[float] = mapped_column(Float, nullable=False, default=15.0)
    min_request_interval_seconds: Mapped[float] = mapped_column(Float, nullable=False, default=0.5)
    terms_status: Mapped[str] = mapped_column(String(128), nullable=False, default="unreviewed")
    discovered_from: Mapped[Optional[str]] = mapped_column(String(128), nullable=True)
    last_status: Mapped[Optional[str]] = mapped_column(String(32), nullable=True)
    last_fetched_count: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    consecutive_zero_runs: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    last_run_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True), nullable=True)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, default=utc_now)
    updated_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, default=utc_now)


class IngestionRunORM(Base):
    __tablename__ = "ingestion_runs"
    __table_args__ = {"schema": "ingestion"}

    run_id: Mapped[str] = mapped_column(String(36), primary_key=True, default=_uuid_str)
    trigger_source: Mapped[str] = mapped_column(String(32), nullable=False, default="manual")
    run_mode: Mapped[str] = mapped_column(String(32), nullable=False, default="daily")
    started_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, default=utc_now)
    finished_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True), nullable=True)
    status: Mapped[str] = mapped_column(String(32), nullable=False, default="running")
    total_fetched: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    total_new: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    total_changed: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    total_unchanged: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    total_quarantined: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    total_closed: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    llm_calls_used: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    llm_tokens_used: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    error_summary: Mapped[Optional[str]] = mapped_column(Text, nullable=True)


class SourceRunORM(Base):
    __tablename__ = "source_runs"
    __table_args__ = (
        Index("idx_source_runs_run_id", "run_id"),
        Index("idx_source_runs_source_key", "source_key", "started_at"),
        {"schema": "ingestion"},
    )

    id: Mapped[str] = mapped_column(String(36), primary_key=True, default=_uuid_str)
    run_id: Mapped[str] = mapped_column(
        String(36), ForeignKey("ingestion.ingestion_runs.run_id", ondelete="CASCADE"), nullable=False
    )
    source_key: Mapped[str] = mapped_column(String(128), nullable=False)
    source_kind: Mapped[str] = mapped_column(String(32), nullable=False)
    started_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, default=utc_now)
    finished_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True), nullable=True)
    duration_ms: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    status: Mapped[str] = mapped_column(String(32), nullable=False)
    is_complete_snapshot: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False)
    fetched_count: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    new_count: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    changed_count: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    unchanged_count: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    quarantined_count: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    closed_count: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    http_status: Mapped[Optional[int]] = mapped_column(Integer, nullable=True)
    error_class: Mapped[Optional[str]] = mapped_column(String(128), nullable=True)
    error_message: Mapped[Optional[str]] = mapped_column(Text, nullable=True)


class RawCaptureORM(Base):
    __tablename__ = "raw_captures"
    __table_args__ = (
        Index("idx_raw_captures_source_hash", "source_key", "raw_hash"),
        {"schema": "ingestion"},
    )

    id: Mapped[str] = mapped_column(String(36), primary_key=True, default=_uuid_str)
    run_id: Mapped[str] = mapped_column(
        String(36), ForeignKey("ingestion.ingestion_runs.run_id", ondelete="CASCADE"), nullable=False
    )
    source_key: Mapped[str] = mapped_column(String(128), nullable=False)
    external_job_id: Mapped[Optional[str]] = mapped_column(String(256), nullable=True)
    canonical_url: Mapped[str] = mapped_column(Text, nullable=False)
    raw_hash: Mapped[str] = mapped_column(String(64), nullable=False)
    payload: Mapped[Dict[str, Any]] = mapped_column(JSONType, nullable=False, default=dict)
    fetched_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, default=utc_now)


class QuarantineRecordORM(Base):
    __tablename__ = "quarantine_records"
    __table_args__ = (
        Index("idx_quarantine_source_created", "source_key", "created_at"),
        {"schema": "ingestion"},
    )

    id: Mapped[str] = mapped_column(String(36), primary_key=True, default=_uuid_str)
    run_id: Mapped[str] = mapped_column(
        String(36), ForeignKey("ingestion.ingestion_runs.run_id", ondelete="CASCADE"), nullable=False
    )
    source_key: Mapped[str] = mapped_column(String(128), nullable=False)
    external_job_id: Mapped[Optional[str]] = mapped_column(String(256), nullable=True)
    canonical_url: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    raw_hash: Mapped[Optional[str]] = mapped_column(String(64), nullable=True)
    reason_code: Mapped[str] = mapped_column(String(64), nullable=False)
    reason_detail: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    policy_version: Mapped[str] = mapped_column(String(64), nullable=False)
    payload_excerpt: Mapped[Dict[str, Any]] = mapped_column(JSONType, nullable=False, default=dict)
    retry_count: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, default=utc_now)
    resolved_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True), nullable=True)


class LLMBudgetUsageORM(Base):
    __tablename__ = "llm_budget_usage"
    __table_args__ = {"schema": "ingestion"}

    period_month: Mapped[str] = mapped_column(String(7), primary_key=True)
    calls_used: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    tokens_used: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    updated_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, default=utc_now)


class CompanyORM(Base):
    __tablename__ = "companies"
    __table_args__ = (
        Index("idx_companies_normalized_name", "normalized_name"),
        Index("idx_companies_normalized_domain", "normalized_domain"),
        {"schema": "catalog"},
    )

    id: Mapped[str] = mapped_column(String(36), primary_key=True, default=_uuid_str)
    canonical_name: Mapped[str] = mapped_column(Text, nullable=False)
    normalized_name: Mapped[str] = mapped_column(Text, nullable=False)
    website_url: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    normalized_domain: Mapped[Optional[str]] = mapped_column(String(255), nullable=True)
    description: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    industry: Mapped[Optional[str]] = mapped_column(String(128), nullable=True)
    company_size_band: Mapped[Optional[str]] = mapped_column(String(64), nullable=True)
    headquarters_locations: Mapped[List[str]] = mapped_column(JSONType, nullable=False, default=list)
    company_email: Mapped[Optional[str]] = mapped_column(String(255), nullable=True)
    company_phone: Mapped[Optional[str]] = mapped_column(String(64), nullable=True)
    merge_state: Mapped[str] = mapped_column(String(32), nullable=False, default="active")
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, default=utc_now)
    updated_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, default=utc_now)
    last_verified_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, default=utc_now)


class CompanySourceORM(Base):
    __tablename__ = "company_sources"
    __table_args__ = (
        UniqueConstraint("source_key", "external_company_id", name="uq_company_sources_source_external"),
        {"schema": "catalog"},
    )

    id: Mapped[str] = mapped_column(String(36), primary_key=True, default=_uuid_str)
    company_id: Mapped[str] = mapped_column(
        String(36), ForeignKey("catalog.companies.id", ondelete="CASCADE"), nullable=False
    )
    source_key: Mapped[str] = mapped_column(String(128), nullable=False)
    external_company_id: Mapped[str] = mapped_column(String(256), nullable=False)
    careers_url: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    source_company_name: Mapped[str] = mapped_column(Text, nullable=False)
    source_website_url: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    content_hash: Mapped[str] = mapped_column(String(64), nullable=False)
    verification_state: Mapped[str] = mapped_column(String(32), nullable=False, default="observed")
    field_provenance: Mapped[Dict[str, Any]] = mapped_column(JSONType, nullable=False, default=dict)
    first_seen_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, default=utc_now)
    last_seen_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, default=utc_now)


class JobORM(Base):
    __tablename__ = "jobs"
    __table_args__ = (
        Index("idx_jobs_company_id", "company_id"),
        Index("ix_v0_job_page", "active_state", "created_at", "id"),
        Index("idx_jobs_active_state", "active_state", "last_verified_at"),
        {"schema": "catalog"},
    )

    id: Mapped[str] = mapped_column(String(36), primary_key=True, default=_uuid_str)
    company_id: Mapped[str] = mapped_column(
        String(36), ForeignKey("catalog.companies.id", ondelete="RESTRICT"), nullable=False
    )
    current_revision_id: Mapped[Optional[str]] = mapped_column(
        String(36),
        ForeignKey(
            "catalog.job_revisions.revision_id",
            name="fk_jobs_current_revision",
            use_alter=True,
            ondelete="SET NULL",
        ),
        nullable=True,
    )
    active_state: Mapped[str] = mapped_column(String(32), nullable=False, default="open")
    first_seen_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, default=utc_now)
    last_seen_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, default=utc_now)
    last_verified_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, default=utc_now)
    closed_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True), nullable=True)
    expiry_reason: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    consecutive_missing_count: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, default=utc_now)
    updated_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, default=utc_now)


class JobRevisionORM(Base):
    __tablename__ = "job_revisions"
    __table_args__ = (
        Index("idx_job_revisions_job_id", "job_id", "created_at"),
        Index("idx_job_revisions_nigeria", "nigeria_applicable", "africa_applicable", "global_remote"),
        Index("idx_job_revisions_countries_gin", "allowed_work_countries", postgresql_using="gin"),
        Index("idx_job_revisions_regions_gin", "allowed_work_regions", postgresql_using="gin"),
        {"schema": "catalog"},
    )

    revision_id: Mapped[str] = mapped_column(String(36), primary_key=True, default=_uuid_str)
    job_id: Mapped[str] = mapped_column(
        String(36), ForeignKey("catalog.jobs.id", ondelete="CASCADE"), nullable=False
    )
    content_hash: Mapped[str] = mapped_column(String(64), nullable=False)
    schema_version: Mapped[str] = mapped_column(String(32), nullable=False, default="canonical.v1")
    title: Mapped[str] = mapped_column(Text, nullable=False)
    summary: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    description_html: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    description_text: Mapped[str] = mapped_column(Text, nullable=False)
    responsibilities: Mapped[List[str]] = mapped_column(JSONType, nullable=False, default=list)
    requirements: Mapped[List[str]] = mapped_column(JSONType, nullable=False, default=list)
    preferred_qualifications: Mapped[List[str]] = mapped_column(JSONType, nullable=False, default=list)
    skills: Mapped[List[str]] = mapped_column(JSONType, nullable=False, default=list)
    languages: Mapped[List[str]] = mapped_column(JSONType, nullable=False, default=list)
    occupation_category: Mapped[str] = mapped_column(String(64), nullable=False, default="uncategorized")
    role_family: Mapped[Optional[str]] = mapped_column(String(128), nullable=True)
    specialization_tags: Mapped[List[str]] = mapped_column(JSONType, nullable=False, default=list)
    source_category: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    taxonomy_version: Mapped[str] = mapped_column(String(32), nullable=False)
    is_tech_role: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False)
    experience_level: Mapped[Optional[str]] = mapped_column(String(32), nullable=True)
    experience_years_min: Mapped[Optional[int]] = mapped_column(Integer, nullable=True)
    experience_years_max: Mapped[Optional[int]] = mapped_column(Integer, nullable=True)
    employment_type: Mapped[Optional[str]] = mapped_column(String(64), nullable=True)
    commitment_type: Mapped[Optional[str]] = mapped_column(String(64), nullable=True)
    work_mode: Mapped[str] = mapped_column(String(16), nullable=False, default="unknown")
    work_locations: Mapped[List[str]] = mapped_column(JSONType, nullable=False, default=list)
    allowed_work_countries: Mapped[List[str]] = mapped_column(JSONType, nullable=False, default=list)
    allowed_work_regions: Mapped[List[str]] = mapped_column(JSONType, nullable=False, default=list)
    excluded_countries: Mapped[List[str]] = mapped_column(JSONType, nullable=False, default=list)
    global_remote: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False)
    location_status: Mapped[str] = mapped_column(String(16), nullable=False, default="unknown")
    v0_eligible: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False)
    deadline_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True))
    nigeria_applicable: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False)
    africa_applicable: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False)
    emea_applicable: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False)
    visa_or_authorization_required: Mapped[Optional[bool]] = mapped_column(Boolean, nullable=True)
    sponsorship_available: Mapped[Optional[bool]] = mapped_column(Boolean, nullable=True)
    relocation_supported: Mapped[Optional[bool]] = mapped_column(Boolean, nullable=True)
    salary_min: Mapped[Optional[float]] = mapped_column(Numeric(14, 2), nullable=True)
    salary_max: Mapped[Optional[float]] = mapped_column(Numeric(14, 2), nullable=True)
    salary_currency: Mapped[Optional[str]] = mapped_column(String(8), nullable=True)
    salary_period: Mapped[Optional[str]] = mapped_column(String(16), nullable=True)
    salary_display: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    application_deadline: Mapped[Optional[str]] = mapped_column(String(64), nullable=True)
    working_hours: Mapped[Optional[str]] = mapped_column(String(128), nullable=True)
    timezone: Mapped[Optional[str]] = mapped_column(String(128), nullable=True)
    benefits: Mapped[List[str]] = mapped_column(JSONType, nullable=False, default=list)
    field_provenance: Mapped[Dict[str, Any]] = mapped_column(JSONType, nullable=False, default=dict)
    extraction_method: Mapped[str] = mapped_column(String(32), nullable=False, default="deterministic")
    model_id: Mapped[Optional[str]] = mapped_column(String(64), nullable=True)
    prompt_schema_version: Mapped[Optional[str]] = mapped_column(String(64), nullable=True)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, default=utc_now)


class JobSourceListingORM(Base):
    __tablename__ = "job_source_listings"
    __table_args__ = (
        UniqueConstraint("source_key", "canonical_source_job_url", name="uq_source_canonical_url"),
        Index(
            "uq_job_source_listings_ext_id",
            "source_key",
            "external_job_id",
            unique=True,
            postgresql_where=text("external_job_id IS NOT NULL"),
            sqlite_where=text("external_job_id IS NOT NULL"),
        ),
        Index("ix_v0_listing", "job_id", "source_status", "last_seen_at"),
        Index("idx_job_source_listings_job_id", "job_id"),
        Index("idx_job_source_listings_source_key", "source_key", "source_status"),
        {"schema": "catalog"},
    )

    id: Mapped[str] = mapped_column(String(36), primary_key=True, default=_uuid_str)
    job_id: Mapped[str] = mapped_column(
        String(36), ForeignKey("catalog.jobs.id", ondelete="CASCADE"), nullable=False
    )
    source_key: Mapped[str] = mapped_column(String(128), nullable=False)
    external_job_id: Mapped[Optional[str]] = mapped_column(String(256), nullable=True)
    canonical_source_job_url: Mapped[str] = mapped_column(Text, nullable=False)
    private_application_url: Mapped[str] = mapped_column(Text, nullable=False)
    aggregator_employer_name: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    is_aggregator: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False)
    verified_on_ats: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False)
    etag: Mapped[Optional[str]] = mapped_column(String(256), nullable=True)
    source_posted_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True), nullable=True)
    source_updated_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True), nullable=True)
    raw_content_hash: Mapped[str] = mapped_column(String(64), nullable=False)
    source_status: Mapped[str] = mapped_column(String(32), nullable=False, default="open")
    last_run_id: Mapped[Optional[str]] = mapped_column(
        String(36), ForeignKey("ingestion.ingestion_runs.run_id", ondelete="SET NULL"), nullable=True
    )
    first_seen_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, default=utc_now)
    last_seen_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, default=utc_now)


class DuplicateCandidateORM(Base):
    __tablename__ = "duplicate_candidates"
    __table_args__ = (
        UniqueConstraint("job_a_id", "job_b_id", name="uq_duplicate_pair"),
        {"schema": "catalog"},
    )

    id: Mapped[str] = mapped_column(String(36), primary_key=True, default=_uuid_str)
    job_a_id: Mapped[str] = mapped_column(
        String(36), ForeignKey("catalog.jobs.id", ondelete="CASCADE"), nullable=False
    )
    job_b_id: Mapped[str] = mapped_column(
        String(36), ForeignKey("catalog.jobs.id", ondelete="CASCADE"), nullable=False
    )
    match_reason: Mapped[str] = mapped_column(String(64), nullable=False)
    similarity_score: Mapped[float] = mapped_column(Float, nullable=False)
    status: Mapped[str] = mapped_column(String(32), nullable=False, default="pending_review")
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, default=utc_now)
