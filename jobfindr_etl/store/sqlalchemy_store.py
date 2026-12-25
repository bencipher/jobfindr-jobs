"""Unified SQLAlchemy 2.0 CanonicalStore implementation (PostgreSQL + SQLite)."""

from __future__ import annotations

from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
import hashlib
import json
from uuid import NAMESPACE_URL, uuid5
import logging
import threading
from typing import Any, Dict, Iterator, List, Optional, Set, Tuple

from ..geography import eligible_for_v0
from ..liveness_dates import deadline_utc
from sqlalchemy.exc import ArgumentError
from sqlalchemy import create_engine, func, select, text, update
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.dialects.sqlite import insert as sqlite_insert
from sqlalchemy.engine import Engine
from sqlalchemy.orm import Session, sessionmaker

from ..db.models import (
    Base,
    CompanyORM,
    CompanySourceORM,
    DuplicateCandidateORM,
    IngestionRunORM,
    JobORM,
    JobRevisionORM,
    JobSourceListingORM,
    JobSourceORM,
    LLMBudgetUsageORM,
    QuarantineRecordORM,
    RawCaptureORM,
    SourceRunORM,
    utc_now,
)
from ..schemas import FetchReceipt, NormalizedJobRecord, SourceConfig
from ..url_utils import is_slug_derived_name
from .base import (
    CachedCompanyProfile,
    CommitOutcome,
    ExistingListingRef,
    LivenessTarget,
    SourceListingIndex,
)

logger = logging.getLogger(__name__)
_SQLITE_LOCKS: Dict[str, threading.Lock] = {}
_SQLITE_LOCKS_GUARD = threading.Lock()
_CHUNK_SIZE = 200


def _ensure_utc(dt: Optional[datetime]) -> Optional[datetime]:
    """Normalize SQLite naive datetimes back to timezone-aware UTC."""
    if dt is None:
        return None
    return dt if dt.tzinfo is not None else dt.replace(tzinfo=timezone.utc)


def normalize_sqlalchemy_url(url: str) -> str:
    """Fail closed before opening a connection to another application's database."""
    if url.startswith("sqlite:"):
        return url
    from sqlalchemy.engine import make_url

    try:
        parsed = make_url(url)
    except (ValueError, TypeError, ArgumentError):
        raise ValueError("Invalid POSTGRES_URI") from None
    if parsed.get_backend_name() not in ("postgresql", "postgres") or parsed.database != "jobfindr":
        raise ValueError("POSTGRES_URI must target PostgreSQL database jobfindr")
    if not parsed.host or set(parsed.query) - {"sslmode", "sslrootcert", "sslcert", "sslkey"}:
        raise ValueError("Invalid PostgreSQL host or connection options")
    if parsed.host not in ("localhost", "127.0.0.1", "::1") and parsed.query.get("sslmode") != "verify-full":
        raise ValueError("Use a private tunnel or verified TLS for POSTGRES_URI")
    return parsed.set(drivername="postgresql+psycopg").render_as_string(hide_password=False)


class SQLAlchemyCanonicalStore:
    """Single ORM-backed canonical store serving both PostgreSQL and SQLite."""

    def __init__(self, database_url: str, *, echo: bool = False) -> None:
        self.database_url = normalize_sqlalchemy_url(database_url)
        self._is_sqlite = self.database_url.startswith("sqlite")

        connect_args: Dict[str, Any] = {"check_same_thread": False} if self._is_sqlite else {"connect_timeout": 5}
        self.engine: Engine = create_engine(
            self.database_url,
            echo=echo,
            future=True,
            pool_pre_ping=True,
            hide_parameters=True,
            **({} if self._is_sqlite else {"pool_size": 2, "max_overflow": 0, "pool_timeout": 5}),
            connect_args=connect_args,
        )
        if self._is_sqlite:
            self.engine = self.engine.execution_options(
                schema_translate_map={"ingestion": None, "catalog": None}
            )
        self._session_factory = sessionmaker(bind=self.engine, expire_on_commit=False)

    def _session(self) -> Session:
        return self._session_factory()

    def ensure_schema(self) -> None:
        """Offline fixture setup only. Alembic owns PostgreSQL DDL."""
        if not self._is_sqlite:
            raise RuntimeError("Use Alembic for PostgreSQL")
        Base.metadata.create_all(self.engine)


    def _insert(self, model: Any):
        return sqlite_insert(model) if self._is_sqlite else pg_insert(model)

    @contextmanager
    def pipeline_lock(self, lock_name: str = "jobfindr_etl") -> Iterator[bool]:
        """Advisory lock preventing concurrent overlapping ETL / stale runs."""
        if self._is_sqlite:
            key = f"{self.database_url}:{lock_name}"
            with _SQLITE_LOCKS_GUARD:
                lock = _SQLITE_LOCKS.setdefault(key, threading.Lock())
            acquired = lock.acquire(blocking=False)
            if not acquired:
                yield False
                return
            try:
                yield True
            finally:
                lock.release()
            return

        lock_key = int.from_bytes(hashlib.sha256(lock_name.encode("utf-8")).digest()[:8], "big", signed=True)
        # Use AUTOCOMMIT so the advisory lock connection NEVER sits IDLE IN TRANSACTION for up to 60 minutes!
        conn = self.engine.connect().execution_options(isolation_level="AUTOCOMMIT")
        try:
            acquired = bool(conn.execute(text("SELECT pg_try_advisory_lock(:k)"), {"k": lock_key}).scalar())
            if not acquired:
                yield False
                return
            try:
                yield True
            finally:
                try:
                    conn.execute(text("SELECT pg_advisory_unlock(:k)"), {"k": lock_key})
                except Exception as exc:
                    logger.warning(
                        "Failed to unlock advisory lock %s (closing connection releases lock): %s",
                        lock_name,
                        type(exc).__name__,
                    )
                    conn.invalidate()
        finally:
            conn.close()

    # ------------------------------------------------------------------
    # Dynamic source registry (`ingestion.job_sources`)
    # ------------------------------------------------------------------

    def upsert_job_source(
        self,
        source: SourceConfig,
        *,
        discovered_from: Optional[str] = None,
        sync_config: bool = False,
    ) -> bool:
        """Race-safe ON CONFLICT upsert into `ingestion.job_sources`; returns True iff newly created."""
        now = utc_now()
        stmt = (
            self._insert(JobSourceORM)
            .values(
                source_key=source.source_key,
                adapter=source.adapter,
                source_kind=source.source_kind,
                enabled=source.enabled,
                board_token=source.board_token,
                feed_url=source.feed_url,
                company_name=source.company_name,
                company_website=source.company_website,
                is_aggregator=source.is_aggregator,
                max_pages=source.max_pages,
                timeout_seconds=source.timeout_seconds,
                min_request_interval_seconds=source.min_request_interval_seconds,
                terms_status=source.terms_status,
                discovered_from=discovered_from,
                created_at=now,
                updated_at=now,
            )
            .on_conflict_do_nothing(index_elements=[JobSourceORM.source_key])
            .returning(JobSourceORM.source_key)
        )
        with self._session() as session:
            inserted_row = session.execute(stmt).first()
            if inserted_row is not None:
                session.commit()
                return True

            existing = session.get(JobSourceORM, source.source_key)
            if existing is not None:
                # Never let a disabled/failed discovery probe clobber metadata of an existing active board
                if not sync_config and not source.enabled and existing.enabled:
                    session.commit()
                    return False
                existing.feed_url = source.feed_url or existing.feed_url
                existing.company_name = source.company_name or existing.company_name
                existing.company_website = source.company_website or existing.company_website
                existing.terms_status = source.terms_status or existing.terms_status
                if sync_config:
                    existing.enabled = source.enabled
                    existing.max_pages = source.max_pages
                    existing.timeout_seconds = source.timeout_seconds
                    existing.min_request_interval_seconds = source.min_request_interval_seconds
                existing.updated_at = now
            session.commit()
            return False

    def list_enabled_job_sources(self) -> List[SourceConfig]:
        """Return enabled boards ordered newly-discovered & least-recently-scraped first (prevents cap starvation)."""
        with self._session() as session:
            rows = session.scalars(
                select(JobSourceORM)
                .where(JobSourceORM.enabled.is_(True))
                .order_by(
                    JobSourceORM.last_run_at.is_(None).desc(),
                    JobSourceORM.last_run_at.asc(),
                    JobSourceORM.source_key.asc(),
                )
            ).all()
            return [
                SourceConfig(
                    source_key=r.source_key,
                    adapter=r.adapter,
                    source_kind=r.source_kind,  # type: ignore[arg-type]
                    enabled=r.enabled,
                    board_token=r.board_token,
                    feed_url=r.feed_url,
                    company_name=r.company_name,
                    company_website=r.company_website,
                    is_aggregator=r.is_aggregator,
                    max_pages=r.max_pages,
                    timeout_seconds=r.timeout_seconds,
                    min_request_interval_seconds=r.min_request_interval_seconds,
                    terms_status=r.terms_status,
                )
                for r in rows
            ]

    def list_all_job_source_keys(self) -> Set[str]:
        """Return ALL source keys (enabled and disabled) so discovery never re-probes dead/disabled boards."""
        with self._session() as session:
            return set(session.scalars(select(JobSourceORM.source_key)).all())

    # ------------------------------------------------------------------
    # Run & budget telemetry
    # ------------------------------------------------------------------

    def start_run(self, trigger_source: str, run_mode: str) -> str:
        with self._session() as session:
            run = IngestionRunORM(trigger_source=trigger_source, run_mode=run_mode, status="running")
            session.add(run)
            session.commit()
            return run.run_id

    def finish_run(
        self,
        run_id: str,
        status: str,
        counts: Dict[str, int],
        error_summary: Optional[str] = None,
    ) -> None:
        with self._session() as session:
            run = session.get(IngestionRunORM, run_id)
            if run is None:
                return
            run.finished_at = utc_now()
            run.status = status
            run.total_fetched = counts.get("fetched", 0)
            run.total_new = counts.get("new", 0)
            run.total_changed = counts.get("changed", 0)
            run.total_unchanged = counts.get("unchanged", 0)
            run.total_quarantined = counts.get("quarantined", 0)
            run.total_closed = counts.get("closed", 0)
            run.llm_calls_used = counts.get("llm_calls", 0)
            run.llm_tokens_used = counts.get("llm_tokens", 0)
            run.error_summary = error_summary
            session.commit()

    def record_source_run(self, run_id: str, receipt: FetchReceipt, counts: Dict[str, int]) -> None:
        now = utc_now()
        with self._session() as session:
            session.add(
                SourceRunORM(
                    run_id=run_id,
                    source_key=receipt.source_key,
                    source_kind=receipt.source_kind,
                    finished_at=now,
                    duration_ms=receipt.duration_ms,
                    status=receipt.status,
                    is_complete_snapshot=receipt.is_complete_snapshot,
                    fetched_count=receipt.fetched_count,
                    new_count=counts.get("new", 0),
                    changed_count=counts.get("changed", 0),
                    unchanged_count=counts.get("unchanged", 0),
                    quarantined_count=counts.get("quarantined", 0),
                    closed_count=counts.get("closed", 0),
                    http_status=receipt.http_status,
                    error_class=receipt.error_class,
                    error_message=receipt.error_message,
                )
            )
            src = session.get(JobSourceORM, receipt.source_key)
            if src is not None:
                src.last_status = receipt.status
                src.last_fetched_count = receipt.fetched_count
                src.last_run_at = now
                src.updated_at = now
                if receipt.status == "complete" and receipt.fetched_count == 0:
                    src.consecutive_zero_runs += 1
                    if src.consecutive_zero_runs >= 3:
                        logger.warning(
                            "Source %s has returned 0 jobs for %d consecutive complete runs.",
                            receipt.source_key,
                            src.consecutive_zero_runs,
                        )
                elif receipt.fetched_count > 0:
                    src.consecutive_zero_runs = 0
            session.commit()

    def get_monthly_llm_calls(self, period_month: str) -> int:
        with self._session() as session:
            row = session.get(LLMBudgetUsageORM, period_month)
            return int(row.calls_used) if row else 0

    def increment_monthly_llm_usage(self, period_month: str, calls: int, tokens: int) -> int:
        """Atomic SQL UPSERT returning the updated monthly total so concurrent runs stay bounded."""
        now = utc_now()
        stmt = (
            self._insert(LLMBudgetUsageORM)
            .values(
                period_month=period_month,
                calls_used=calls,
                tokens_used=tokens,
                updated_at=now,
            )
            .on_conflict_do_update(
                index_elements=[LLMBudgetUsageORM.period_month],
                set_={
                    "calls_used": LLMBudgetUsageORM.calls_used + calls,
                    "tokens_used": LLMBudgetUsageORM.tokens_used + tokens,
                    "updated_at": now,
                },
            )
            .returning(LLMBudgetUsageORM.calls_used)
        )
        with self._session() as session:
            updated_calls = int(session.execute(stmt).scalar_one())
            session.commit()
            return updated_calls

    # ------------------------------------------------------------------
    # Incremental lookup, canonical commit,
    # ------------------------------------------------------------------

    @staticmethod
    def _find_listing_in_session(
        session: Session,
        source_key: str,
        external_job_id: Optional[str],
        canonical_url: str,
    ) -> Optional[Tuple[JobSourceListingORM, JobORM]]:
        row = None
        if external_job_id:
            row = session.execute(
                select(JobSourceListingORM, JobORM)
                .join(JobORM, JobORM.id == JobSourceListingORM.job_id)
                .where(
                    JobSourceListingORM.source_key == source_key,
                    JobSourceListingORM.external_job_id == external_job_id,
                )
            ).first()
        if row is None:
            row = session.execute(
                select(JobSourceListingORM, JobORM)
                .join(JobORM, JobORM.id == JobSourceListingORM.job_id)
                .where(
                    JobSourceListingORM.source_key == source_key,
                    JobSourceListingORM.canonical_source_job_url == canonical_url,
                )
            ).first()
        return (row[0], row[1]) if row is not None else None

    def get_cached_company_profile(self, source_key: str) -> Optional[CachedCompanyProfile]:
        """Return existing `catalog.companies` profile for a direct-ATS board in 1 indexed query."""
        with self._session() as session:
            row = session.execute(
                select(CompanyORM)
                .join(CompanySourceORM, CompanySourceORM.company_id == CompanyORM.id)
                .where(CompanySourceORM.source_key == source_key)
                .order_by(CompanySourceORM.last_seen_at.desc())
                .limit(1)
            ).scalar_one_or_none()
            if row is None:
                return None
            return CachedCompanyProfile(
                company_id=row.id,
                canonical_name=row.canonical_name,
                website_url=row.website_url,
                normalized_domain=row.normalized_domain,
                description=row.description,
                industry=row.industry,
                company_size_band=row.company_size_band,
            )

    def load_source_listing_index(self, source_key: str) -> SourceListingIndex:
        """Preload all existing listings (including current deadline) for `source_key` in 1 SQL query."""
        index = SourceListingIndex()
        with self._session() as session:
            rows = session.execute(
                select(
                    JobSourceListingORM.id,
                    JobSourceListingORM.job_id,
                    JobSourceListingORM.external_job_id,
                    JobSourceListingORM.canonical_source_job_url,
                    JobSourceListingORM.raw_content_hash,
                    JobSourceListingORM.verified_on_ats,
                    JobSourceListingORM.is_aggregator,
                    JobSourceListingORM.etag,
                    JobSourceListingORM.source_updated_at,
                    JobORM.current_revision_id,
                    JobORM.active_state,
                    JobORM.expiry_reason,
                    JobRevisionORM.application_deadline,
                )
                .join(JobORM, JobORM.id == JobSourceListingORM.job_id)
                .outerjoin(JobRevisionORM, JobRevisionORM.revision_id == JobORM.current_revision_id)
                .where(JobSourceListingORM.source_key == source_key)
            ).all()
            for row in rows:
                ref = ExistingListingRef(
                    source_listing_id=row.id,
                    job_id=row.job_id,
                    current_revision_id=row.current_revision_id,
                    raw_content_hash=row.raw_content_hash,
                    verified_on_ats=row.verified_on_ats,
                    is_aggregator=row.is_aggregator,
                    etag=row.etag,
                    source_updated_at=_ensure_utc(row.source_updated_at),
                    active_state=row.active_state,
                    expiry_reason=row.expiry_reason,
                    application_deadline=row.application_deadline,
                )
                if row.external_job_id:
                    index.by_external_id[row.external_job_id] = ref
                index.by_canonical_url[row.canonical_source_job_url] = ref
        return index

    def bulk_touch_unchanged_listings(self, refs: List[ExistingListingRef], run_id: str) -> None:
        """Refresh pairs of listings and jobs in transactions of at most 200 rows.

        Unchanged CLOSED jobs (e.g. expired deadlines still on an ATS board) update only `last_seen_at`
        and NEVER reopen or overwrite `source_status='closed'`.
        """
        now = utc_now()
        for start in range(0, len(refs), 100):
            batch = refs[start:start + 100]
            with self._session() as session, session.begin():
                for is_open in (True, False):
                    group = [r for r in batch if (r.active_state == "open") == is_open]
                    if not group:
                        continue
                    listing_fields = dict(last_seen_at=now, last_run_id=run_id)
                    job_fields = dict(last_seen_at=now, updated_at=now)
                    if is_open:
                        listing_fields.update(source_status="open")
                        job_fields.update(last_verified_at=now, consecutive_missing_count=0)
                    session.execute(update(JobSourceListingORM)
                                    .where(JobSourceListingORM.id.in_([r.source_listing_id for r in group]))
                                    .values(**listing_fields))
                    session.execute(update(JobORM).where(JobORM.id.in_([r.job_id for r in group]))
                                    .values(**job_fields))

    def _resolve_or_upsert_company(self, session: Session, record: NormalizedJobRecord, now: datetime) -> str:
        cs = session.execute(
            select(CompanySourceORM).where(
                CompanySourceORM.source_key == record.source_key,
                CompanySourceORM.external_company_id == record.company_external_id,
            )
        ).scalar_one_or_none()
        company: Optional[CompanyORM] = session.get(CompanyORM, cs.company_id) if cs else None

        if company is None and record.company_normalized_domain:
            domain_matches = session.execute(
                select(CompanyORM).where(CompanyORM.normalized_domain == record.company_normalized_domain)
            ).scalars().all()
            # Never silently merge two distinct company names that merely share a domain; require normalized name match!
            if len(domain_matches) == 1 and domain_matches[0].normalized_name == record.company_normalized_name:
                company = domain_matches[0]

        if company is None:
            same_name = session.execute(
                select(CompanyORM.id)
                .where(CompanyORM.normalized_name == record.company_normalized_name)
                .limit(1)
            ).first()
            company = CompanyORM(
                canonical_name=record.company_name,
                normalized_name=record.company_normalized_name,
                website_url=record.company_website_url,
                normalized_domain=record.company_normalized_domain,
                description=record.company_description,
                industry=record.company_industry,
                company_size_band=record.company_size_band,
                headquarters_locations=list(record.company_headquarters),
                company_email=record.company_email,
                company_phone=record.company_phone,
                merge_state="merge_candidate" if same_name else "active",
                created_at=now,
                updated_at=now,
                last_verified_at=now,
            )
            session.add(company)
            session.flush()
        else:
            # Upgrade slug-derived placeholder names ("odinlabs" / "Odinlabs" / "Gitlab Org" -> "ODIN Labs" / "GitLab")
            if (
                is_slug_derived_name(company.canonical_name, record.source_key)
                and not is_slug_derived_name(record.company_name, record.source_key)
            ) or (
                not any(ch.isupper() for ch in company.canonical_name)
                and any(ch.isupper() for ch in record.company_name)
            ):
                company.canonical_name = record.company_name
                company.normalized_name = record.company_normalized_name
            company.website_url = company.website_url or record.company_website_url
            company.normalized_domain = company.normalized_domain or record.company_normalized_domain
            company.description = company.description or record.company_description
            company.industry = company.industry or record.company_industry
            company.company_size_band = company.company_size_band or record.company_size_band
            company.company_email = company.company_email or record.company_email
            company.company_phone = company.company_phone or record.company_phone
            company.updated_at = now
            company.last_verified_at = now

        cs_stmt = (
            self._insert(CompanySourceORM)
            .values(
                company_id=company.id,
                source_key=record.source_key,
                external_company_id=record.company_external_id,
                source_company_name=record.company_name,
                source_website_url=record.company_website_url,
                content_hash=record.raw_content_hash,
                verification_state="verified_ats" if record.verified_on_ats else "observed",
                first_seen_at=now,
                last_seen_at=now,
            )
            .on_conflict_do_update(
                index_elements=["source_key", "external_company_id"],
                set_={
                    "source_company_name": record.company_name,
                    "source_website_url": record.company_website_url or (cs.source_website_url if cs else None),
                    "content_hash": record.raw_content_hash,
                    "last_seen_at": now,
                },
            )
        )
        session.execute(cs_stmt)
        return company.id

    def commit_job(
        self,
        run_id: str,
        record: NormalizedJobRecord,
        raw_payload: Dict[str, Any],
        *,
        existing: Optional[ExistingListingRef] = None,
        existing_checked: bool = False,
        resolved_company_id: Optional[str] = None,
        close_reason: Optional[str] = None,
    ) -> CommitOutcome:
        now = utc_now()
        with self._session() as session:
            found: Optional[Tuple[JobSourceListingORM, JobORM]] = None
            if existing is not None:
                l_obj = session.get(JobSourceListingORM, existing.source_listing_id)
                j_obj = session.get(JobORM, existing.job_id)
                if l_obj is not None and j_obj is not None:
                    found = (l_obj, j_obj)
            elif not existing_checked:
                found = self._find_listing_in_session(
                    session, record.source_key, record.source_record_id, record.canonical_source_job_url
                )

            if found is not None:
                listing, job = found
                prev_rev = (
                    session.get(JobRevisionORM, job.current_revision_id)
                    if job.current_revision_id
                    else None
                )
                listing.verified_on_ats = record.verified_on_ats
                listing.is_aggregator = record.is_aggregator
                # Fast path: cosmetic upstream change without normalized diff or state transition -> skip revision bloat
                same_state = (job.active_state == "open" and record.source_status == "open") or (
                    job.active_state == "closed" and record.source_status == "closed"
                )
                if prev_rev and prev_rev.content_hash == record.normalized_content_hash and same_state:
                    listing.raw_content_hash = record.raw_content_hash
                    listing.canonical_source_job_url = record.canonical_source_job_url
                    listing.source_updated_at = record.source_updated_at
                    listing.etag = record.etag
                    listing.last_seen_at = now
                    listing.last_run_id = run_id
                    listing.source_status = record.source_status
                    job.last_seen_at = now
                    if record.source_status == "open":
                        job.last_verified_at = now
                        job.consecutive_missing_count = 0
                    job.updated_at = now
                    session.commit()
                    return CommitOutcome(
                        job_id=job.id,
                        revision_id=job.current_revision_id or "",
                        source_listing_id=listing.id,
                        action="unchanged",
                    )
                action = "changed"
            else:
                listing = None
                job = None
                action = "new"

            # A reopened role may repeat a prior capture. Reuse its evidence without a preflight SELECT.
            capture_key = json.dumps([record.source_key, record.source_record_id,
                                      record.canonical_source_job_url, record.raw_content_hash])
            session.execute(self._insert(RawCaptureORM).values(
                id=str(uuid5(NAMESPACE_URL, capture_key)),
                run_id=run_id, source_key=record.source_key, external_job_id=record.source_record_id,
                canonical_url=record.canonical_source_job_url, raw_hash=record.raw_content_hash,
                payload=raw_payload, fetched_at=now,
            ).on_conflict_do_nothing(index_elements=["id"]))

            company_id = resolved_company_id or self._resolve_or_upsert_company(session, record, now)

            if job is None:
                job = JobORM(
                    company_id=company_id,
                    active_state="open",
                    first_seen_at=now,
                    last_seen_at=now,
                    last_verified_at=now,
                    consecutive_missing_count=0,
                    created_at=now,
                    updated_at=now,
                )
                session.add(job)
                session.flush()

            geo = record.geography
            rev = JobRevisionORM(
                job_id=job.id,
                content_hash=record.normalized_content_hash,
                schema_version="canonical.v1",
                title=record.title,
                summary=record.summary,
                description_html=record.description_html,
                description_text=record.description_text,
                responsibilities=list(record.responsibilities),
                requirements=list(record.requirements),
                preferred_qualifications=list(record.preferred_qualifications),
                skills=list(record.skills),
                languages=list(record.languages),
                occupation_category=record.occupation_category,
                role_family=record.role_family,
                specialization_tags=list(record.specialization_tags),
                source_category=record.source_category,
                taxonomy_version=record.taxonomy_version,
                is_tech_role=record.is_tech_role,
                experience_level=record.experience_level.value if record.experience_level else None,
                experience_years_min=record.experience_years_min,
                experience_years_max=record.experience_years_max,
                employment_type=record.employment_type,
                commitment_type=record.commitment_type,
                work_mode=record.work_mode.value,
                work_locations=list(geo.work_locations),
                allowed_work_countries=list(geo.allowed_work_countries),
                allowed_work_regions=list(geo.allowed_work_regions),
                excluded_countries=list(geo.excluded_countries),
                global_remote=geo.global_remote,
                location_status=geo.location_status.value,
                nigeria_applicable=geo.nigeria_applicable,
                v0_eligible=eligible_for_v0(record),
                deadline_at=deadline_utc(record.application_deadline),
                africa_applicable=geo.africa_applicable,
                emea_applicable=geo.emea_applicable,
                visa_or_authorization_required=geo.visa_or_authorization_required,
                sponsorship_available=geo.sponsorship_available,
                relocation_supported=geo.relocation_supported,
                salary_min=record.salary_min,
                salary_max=record.salary_max,
                salary_currency=record.salary_currency,
                salary_period=record.salary_period,
                salary_display=record.salary_display,
                application_deadline=record.application_deadline,
                working_hours=record.working_hours,
                timezone=record.timezone,
                benefits=list(record.benefits),
                field_provenance={k: v.model_dump() for k, v in record.field_provenance.items()},
                extraction_method=record.extraction_method,
                model_id=record.model_id,
                prompt_schema_version=record.prompt_schema_version,
                created_at=now,
            )
            session.add(rev)
            session.flush()

            is_closed = record.source_status == "closed"
            job.company_id = company_id
            job.current_revision_id = rev.revision_id
            job.active_state = "closed" if is_closed else "open"
            job.last_seen_at = now
            job.last_verified_at = now
            job.closed_at = now if is_closed else None
            job.expiry_reason = (close_reason or "source_marked_closed") if is_closed else None
            job.consecutive_missing_count = 0
            job.updated_at = now

            if listing is None:
                listing = JobSourceListingORM(
                    job_id=job.id,
                    source_key=record.source_key,
                    external_job_id=record.source_record_id,
                    canonical_source_job_url=record.canonical_source_job_url,
                    private_application_url=record.private_application_url,
                    aggregator_employer_name=record.aggregator_employer_name,
                    is_aggregator=record.is_aggregator,
                    verified_on_ats=record.verified_on_ats,
                    etag=record.etag,
                    source_posted_at=record.source_posted_at,
                    source_updated_at=record.source_updated_at,
                    raw_content_hash=record.raw_content_hash,
                    source_status=record.source_status,
                    last_run_id=run_id,
                    first_seen_at=now,
                    last_seen_at=now,
                )
                session.add(listing)
                session.flush()
            else:
                listing.canonical_source_job_url = record.canonical_source_job_url
                listing.private_application_url = record.private_application_url
                listing.etag = record.etag
                listing.source_updated_at = record.source_updated_at
                listing.raw_content_hash = record.raw_content_hash
                listing.source_status = record.source_status
                listing.last_run_id = run_id
                listing.last_seen_at = now

            dup_count = self._record_duplicate_candidates(session, job.id, record, now)

            session.commit()
            return CommitOutcome(
                job_id=job.id,
                revision_id=rev.revision_id,
                source_listing_id=listing.id,
                action=action,
                duplicate_candidates_recorded=dup_count,
                company_id=company_id,
            )

    def _record_duplicate_candidates(
        self,
        session: Session,
        job_id: str,
        record: NormalizedJobRecord,
        now: datetime,
    ) -> int:
        # Cross-source candidate match requiring same company, same title, same work_mode, and open source listing
        stmt = (
            select(JobORM.id, JobRevisionORM.allowed_work_countries, JobRevisionORM.allowed_work_regions)
            .join(CompanyORM, CompanyORM.id == JobORM.company_id)
            .join(JobRevisionORM, JobRevisionORM.revision_id == JobORM.current_revision_id)
            .join(JobSourceListingORM, JobSourceListingORM.job_id == JobORM.id)
            .where(
                JobORM.id != job_id,
                JobORM.active_state == "open",
                JobSourceListingORM.source_status == "open",
                CompanyORM.normalized_name == record.company_normalized_name,
                func.lower(JobRevisionORM.title) == record.title.lower(),
                JobRevisionORM.work_mode == record.work_mode.value,
                JobSourceListingORM.source_key != record.source_key,
            )
        )
        cur_geo = set(record.geography.allowed_work_countries) | set(record.geography.allowed_work_regions)
        inserted = 0
        for other_id, other_countries, other_regions in session.execute(stmt).all():
            other_geo = set(other_countries or []) | set(other_regions or [])
            # Do not flag regional requisitions in completely disjoint countries as duplicates
            if cur_geo and other_geo and cur_geo.isdisjoint(other_geo):
                continue
            a, b = sorted([job_id, other_id])
            dup_stmt = (
                self._insert(DuplicateCandidateORM)
                .values(
                    job_a_id=a,
                    job_b_id=b,
                    match_reason="company_title_geo_cross_source",
                    similarity_score=0.95,
                    status="pending_review",
                    created_at=now,
                )
                .on_conflict_do_nothing(index_elements=["job_a_id", "job_b_id"])
                .returning(DuplicateCandidateORM.id)
            )
            if session.execute(dup_stmt).first() is not None:
                inserted += 1
        return inserted

    def record_quarantine(
        self,
        run_id: str,
        source_key: str,
        external_job_id: Optional[str],
        canonical_url: Optional[str],
        raw_hash: Optional[str],
        reason_code: str,
        reason_detail: str,
        policy_version: str,
        payload_excerpt: Optional[Dict[str, Any]] = None,
    ) -> None:
        with self._session() as session:
            session.add(
                QuarantineRecordORM(
                    run_id=run_id,
                    source_key=source_key,
                    external_job_id=external_job_id[:256] if external_job_id else None,
                    canonical_url=canonical_url,
                    raw_hash=raw_hash,
                    reason_code=reason_code,
                    reason_detail=reason_detail[:500],
                    policy_version=policy_version,
                    payload_excerpt=payload_excerpt or {},
                )
            )
            session.commit()

    def apply_complete_snapshot_absence(
        self,
        run_id: str,
        source_key: str,
        seen_source_listing_ids: Set[str],
        missing_runs_threshold: int,
    ) -> List[str]:
        now = utc_now()
        closed_job_ids: List[str] = []
        # Keyset pagination keeps both memory and writes bounded on large boards.
        cursor = ""
        while True:
            with self._session() as session, session.begin():
                stmt = (select(JobSourceListingORM, JobORM)
                        .join(JobORM, JobORM.id == JobSourceListingORM.job_id)
                        .where(JobSourceListingORM.source_key == source_key,
                               JobSourceListingORM.id > cursor, JobORM.active_state == "open")
                        .order_by(JobSourceListingORM.id).limit(100))
                pairs = session.execute(stmt).all()
                if not pairs:
                    break
                cursor = pairs[-1][0].id
                absent = {}
                for listing, job in pairs:
                    if listing.id in seen_source_listing_ids:
                        continue
                    listing.source_status = "missing"
                    job.consecutive_missing_count += 1
                    job.updated_at = now
                    if job.consecutive_missing_count >= missing_runs_threshold:
                        absent[job.id] = job
                if absent:
                    session.flush()
                    live = set(session.scalars(select(JobSourceListingORM.job_id).where(
                        JobSourceListingORM.job_id.in_(absent.keys()), JobSourceListingORM.source_status == "open")))
                    for job_id in absent.keys() - live:
                        job = absent[job_id]
                        job.active_state = "closed"
                        job.closed_at = now
                        job.expiry_reason = f"absent_from_complete_snapshot:{source_key}"
                        closed_job_ids.append(job.id)
                if len(pairs) < 100:
                    break
        return closed_job_ids

    def close_job_authoritatively(
        self,
        run_id: str,
        job_id: str,
        reason: str,
    ) -> bool:
        now = utc_now()
        with self._session() as session:
            job = session.get(JobORM, job_id)
            if job is None or job.active_state == "closed":
                return False
            job.active_state = "closed"
            job.closed_at = now
            job.expiry_reason = reason
            job.updated_at = now
            session.commit()
            return True

    def mark_stale_jobs(
        self,
        stale_after_hours: int,
    ) -> int:
        """Atomically mark unverified open jobs `stale`."""
        now = utc_now()
        cutoff = now - timedelta(hours=max(1, stale_after_hours))

        total = 0
        while True:
            with self._session() as session, session.begin():
                overdue = (select(JobORM.id).where(JobORM.active_state == "open",
                           JobORM.last_verified_at < cutoff).order_by(JobORM.id).limit(_CHUNK_SIZE))
                changed = session.execute(update(JobORM).where(JobORM.id.in_(overdue),
                        JobORM.active_state == "open", JobORM.last_verified_at < cutoff)
                        .values(active_state="stale", updated_at=now).returning(JobORM.id)).all()
                total += len(changed)
                if len(changed) < _CHUNK_SIZE:
                    return total

    def list_liveness_targets(self, limit: int = 50, stale_only: bool = True) -> List[LivenessTarget]:
        """Select oldest-verified jobs for bounded HTTP URL liveness verification."""
        states = ["stale"] if stale_only else ["stale", "open"]
        with self._session() as session:
            rows = session.execute(
                select(
                    JobORM.id,
                    JobSourceListingORM.canonical_source_job_url,
                    JobRevisionORM.title,
                )
                .join(JobRevisionORM, JobRevisionORM.revision_id == JobORM.current_revision_id)
                .join(JobSourceListingORM, JobSourceListingORM.job_id == JobORM.id)
                .where(JobORM.active_state.in_(states))
                .order_by(JobORM.last_verified_at.asc())
                .limit(limit)
            ).all()
            seen_jobs: Set[str] = set()
            targets: List[LivenessTarget] = []
            for job_id, url, title in rows:
                if job_id not in seen_jobs:
                    seen_jobs.add(job_id)
                    targets.append(LivenessTarget(job_id=job_id, canonical_url=url, title=title))
            return targets


    def close(self) -> None:
        self.engine.dispose()
