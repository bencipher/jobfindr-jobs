"""Canonical persistence port (Protocol) and shared transactional value objects."""

from __future__ import annotations

from contextlib import AbstractContextManager
from dataclasses import dataclass, field
from datetime import datetime
from typing import Any, Dict, List, Optional, Protocol, Set

from ..schemas import FetchReceipt, NormalizedJobRecord, SourceConfig


@dataclass(frozen=True)
class ExistingListingRef:
    source_listing_id: str
    job_id: str
    current_revision_id: Optional[str]
    raw_content_hash: str
    etag: Optional[str]
    source_updated_at: Optional[datetime]
    active_state: str
    expiry_reason: Optional[str] = None
    verified_on_ats: bool = False
    is_aggregator: bool = False
    application_deadline: Optional[str] = None


@dataclass
class SourceListingIndex:
    """In-memory per-source lookup map loaded in 1 SQL query to eliminate N+1 reads."""

    by_external_id: Dict[str, ExistingListingRef] = field(default_factory=dict)
    by_canonical_url: Dict[str, ExistingListingRef] = field(default_factory=dict)

    def lookup(self, external_job_id: Optional[str], canonical_url: str) -> Optional[ExistingListingRef]:
        if external_job_id and external_job_id in self.by_external_id:
            return self.by_external_id[external_job_id]
        return self.by_canonical_url.get(canonical_url)


@dataclass(frozen=True)
class LivenessTarget:
    job_id: str
    canonical_url: str
    title: str


@dataclass(frozen=True)
class CommitOutcome:
    job_id: str
    revision_id: str
    source_listing_id: str
    action: str  # "new" | "changed" | "unchanged"
    duplicate_candidates_recorded: int = 0
    company_id: Optional[str] = None


@dataclass(frozen=True)
class CachedCompanyProfile:
    """Cached canonical company metadata checked once per board so company info is never re-scraped."""

    company_id: str
    canonical_name: str
    website_url: Optional[str] = None
    normalized_domain: Optional[str] = None
    description: Optional[str] = None
    industry: Optional[str] = None
    company_size_band: Optional[str] = None

    def is_complete_for(self, source_key: Optional[str] = None) -> bool:
        from ..url_utils import is_slug_derived_name

        return bool(self.website_url and self.description and not is_slug_derived_name(self.canonical_name, source_key))


class CanonicalStore(Protocol):
    """Port for canonical persistence (implemented by SQLAlchemyCanonicalStore)."""

    def ensure_schema(self) -> None: ...
    def pipeline_lock(self, lock_name: str = "jobfindr_etl") -> AbstractContextManager[bool]: ...
    def upsert_job_source(
        self,
        source: SourceConfig,
        *,
        discovered_from: Optional[str] = None,
        sync_config: bool = False,
    ) -> bool: ...
    def list_enabled_job_sources(self) -> List[SourceConfig]: ...
    def list_all_job_source_keys(self) -> Set[str]: ...
    def start_run(self, trigger_source: str, run_mode: str) -> str: ...
    def finish_run(self, run_id: str, status: str, counts: Dict[str, int], error_summary: Optional[str] = None) -> None: ...
    def record_source_run(self, run_id: str, receipt: FetchReceipt, counts: Dict[str, int]) -> None: ...
    def get_monthly_llm_calls(self, period_month: str) -> int: ...
    def increment_monthly_llm_usage(self, period_month: str, calls: int, tokens: int) -> int: ...
    def get_cached_company_profile(self, source_key: str) -> Optional[CachedCompanyProfile]: ...
    def load_source_listing_index(self, source_key: str) -> SourceListingIndex: ...
    def bulk_touch_unchanged_listings(self, refs: List[ExistingListingRef], run_id: str) -> None: ...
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
    ) -> CommitOutcome: ...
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
    ) -> None: ...
    def apply_complete_snapshot_absence(
        self,
        run_id: str,
        source_key: str,
        seen_source_listing_ids: Set[str],
        missing_runs_threshold: int,
    ) -> List[str]: ...
    def close_job_authoritatively(
        self,
        run_id: str,
        job_id: str,
        reason: str,
    ) -> bool: ...
    def mark_stale_jobs(
        self,
        stale_after_hours: int,
    ) -> int: ...
    def list_liveness_targets(self, limit: int = 50, stale_only: bool = True) -> List[LivenessTarget]: ...
    def close(self) -> None: ...
