"""End-to-end daily/backfill global ETL orchestrator (Hexagonal / DI + ATS Discovery Lane)."""

from __future__ import annotations

import json
import logging
from datetime import datetime, timezone
from pathlib import Path
from typing import Dict, List, Mapping, Optional, Sequence, Set

from .adapters import BoundedHttpClient, SourceAdapter, get_adapter
from .adapters.llm import NoopJobExtractionAdapter
from .completeness import evaluate_completeness
from .config import ETLSettings
from .discovery import (
    DiscoverySummary,
    LeadDiscoveryProvider,
    run_board_discovery,
)
from .liveness import apply_snapshot_expiry, is_deadline_passed
from .normalization import normalize_raw_job
from .ports.llm import (
    JobExtractionPort,
    LLMBudgetExceededError,
    LLMBudgetTracker,
    LLMExtractionValidationError,
)
from .schemas import FetchReceipt, RawJobEnvelope, RunMetrics, SourceConfig
from .store.base import CachedCompanyProfile, CanonicalStore, ExistingListingRef
from .url_utils import canonicalize_url, is_slug_derived_name

logger = logging.getLogger(__name__)


def load_source_registry(path: str) -> List[SourceConfig]:
    """Load and validate seed feed/source definitions from JSON."""
    raw = json.loads(Path(path).read_text(encoding="utf-8"))
    sources = raw.get("sources") if isinstance(raw, dict) else raw
    if not isinstance(sources, list):
        raise ValueError("Source registry must contain a 'sources' list.")
    return [SourceConfig.model_validate(item) for item in sources]


class ConcurrentRunError(RuntimeError):
    """Raised when another Jobfindr ETL run already holds the database advisory lock."""


def _is_unchanged_known(existing: ExistingListingRef, envelope: RawJobEnvelope) -> bool:
    """Fast early change-detection gate avoiding expensive downstream processing.

    Also matches unchanged `closed` records (e.g. expired-deadline jobs still present on
    an upstream ATS board) so they do NOT enter an infinite daily re-normalize / LLM /
    reopen-then-close loop.
    """
    if (existing.verified_on_ats, existing.is_aggregator) != (envelope.verified_on_ats, envelope.is_aggregator):
        return False
    if (existing.expiry_reason or "").startswith("absent_from_complete_snapshot:"):
        return False
    if existing.active_state not in {"open", "closed"}:
        return False
    if existing.raw_content_hash == envelope.raw_hash:
        return True
    if (
        existing.active_state == "open"
        and existing.source_updated_at is not None
        and envelope.updated_at is not None
        and existing.source_updated_at == envelope.updated_at
        and existing.etag
        and envelope.etag
        and existing.etag == envelope.etag
    ):
        return True
    return False


class JobfindrPipeline:
    """Coordinated global ingestion pipeline receiving all adapters via constructor DI."""

    def __init__(
        self,
        settings: ETLSettings,
        store: CanonicalStore,
        *,
        http_client: Optional[BoundedHttpClient] = None,
        llm_extractor: Optional[JobExtractionPort] = None,
        sources: Optional[List[SourceConfig]] = None,
        adapters: Optional[Mapping[str, SourceAdapter]] = None,
        lead_providers: Optional[Sequence[LeadDiscoveryProvider]] = None,
    ) -> None:
        self.settings = settings
        self.store = store
        self._owns_http = http_client is None
        self.http = http_client or BoundedHttpClient(user_agent=settings.http_user_agent)
        self.llm_extractor: JobExtractionPort = llm_extractor or NoopJobExtractionAdapter(
            budget=LLMBudgetTracker(
                max_calls_per_run=settings.llm_max_calls_per_run,
                max_calls_per_month=settings.llm_max_calls_per_month,
                max_tokens_per_run=settings.llm_max_tokens_per_run,
            )
        )
        self.sources = sources
        self._adapters = adapters
        self.lead_providers: tuple[LeadDiscoveryProvider, ...] = tuple(lead_providers or ())

    def close(self) -> None:
        if self._owns_http:
            self.http.close()

    def _resolve_active_sources(self) -> List[SourceConfig]:
        """Resolve enabled boards from PostgreSQL `ingestion.job_sources` (or explicit test list)."""
        if self.sources is not None:
            return [s for s in self.sources if s.enabled]

        # Optional manual JSON seed import (None by default; ingestion.job_sources is the sole source of truth)
        if self.settings.sources_config_path:
            cfg_path = Path(self.settings.sources_config_path)
            if cfg_path.is_file():
                for src in load_source_registry(str(cfg_path)):
                    self.store.upsert_job_source(src, discovered_from="seed_config", sync_config=True)

        return self.store.list_enabled_job_sources()

    def _discover_new_boards(self) -> DiscoverySummary:
        """Stage 1: Discover and live-verify new direct employer ATS boards into `ingestion.job_sources`."""
        if not self.settings.enable_ats_discovery:
            return DiscoverySummary()
        return run_board_discovery(
            self.lead_providers,
            self.store,
            self.http,
            max_probes=self.settings.max_discovered_boards_per_run,
        )

    def run(self, *, source_filter: Optional[str] = None) -> RunMetrics:
        with self.store.pipeline_lock("jobfindr_etl_run") as acquired:
            if not acquired:
                raise ConcurrentRunError("Another Jobfindr ETL run already holds the pipeline advisory lock.")
            return self._run_locked(source_filter=source_filter)

    def _run_locked(self, *, source_filter: Optional[str] = None) -> RunMetrics:
        started_at = datetime.now(timezone.utc)

        # Stage 1: Auto-discover new direct ATS boards (Ashby, Greenhouse, Lever, Workable, SmartRecruiters)
        discovery = DiscoverySummary()
        if self.sources is None and not source_filter:
            discovery = self._discover_new_boards()

        # Stage 2: Load all enabled boards from ingestion.job_sources and scrape jobs
        enabled_sources = self._resolve_active_sources()
        if source_filter:
            needle = source_filter.strip().lower()
            enabled_sources = [
                s for s in enabled_sources if s.source_key.lower() == needle or s.adapter.lower() == needle
            ]
            if not enabled_sources:
                raise ValueError(f"No enabled sources matched --source={source_filter!r}")

        run_id = self.store.start_run(
            trigger_source=self.settings.trigger_source,
            run_mode=self.settings.run_mode,
        )

        totals = {
            "fetched": 0,
            "new": 0,
            "changed": 0,
            "unchanged": 0,
            "quarantined": 0,
            "closed": 0,
            "duplicate_candidates": 0,
        }

        try:
            # Crash-safe monthly LLM budget accounting: persist immediately on EVERY call
            period_month = started_at.strftime("%Y-%m")
            self.llm_extractor.budget.begin_run(
                self.store.get_monthly_llm_calls(period_month),
                lambda calls, tokens: self.store.increment_monthly_llm_usage(period_month, calls, tokens),
            )

            sources_complete = 0
            sources_partial = 0
            sources_partial_errored = 0
            sources_failed = 0
            per_source_summaries: List[Dict[str, object]] = []
            remaining_run_job_budget = self.settings.max_total_jobs_per_run

            for source in enabled_sources:
                if remaining_run_job_budget <= 0:
                    logger.warning(
                        "Run safety ceiling (%d total jobs) reached; deferring remaining boards to next run.",
                        self.settings.max_total_jobs_per_run,
                    )
                    break

                max_jobs_for_board = min(self.settings.max_jobs_per_source, remaining_run_job_budget)
                adapter, receipt = self._fetch_source_isolated(source, max_jobs_for_board)
                remaining_run_job_budget -= receipt.fetched_count

                if receipt.status == "complete":
                    sources_complete += 1
                elif receipt.status == "partial":
                    sources_partial += 1
                    if receipt.error_class:
                        sources_partial_errored += 1
                else:
                    sources_failed += 1

                src_counts = self._process_source_receipt(run_id, source, adapter, receipt)
                self.store.record_source_run(run_id, receipt, src_counts)

                totals["fetched"] += receipt.fetched_count
                for k in (
                    "new",
                    "changed",
                    "unchanged",
                    "quarantined",
                    "closed",
                    "duplicate_candidates",
                ):
                    totals[k] += src_counts[k]

                per_source_summaries.append(
                    {
                        "source_key": receipt.source_key,
                        "status": receipt.status,
                        "is_complete_snapshot": receipt.is_complete_snapshot,
                        "fetched": receipt.fetched_count,
                        "new": src_counts["new"],
                        "changed": src_counts["changed"],
                        "unchanged": src_counts["unchanged"],
                        "quarantined": src_counts["quarantined"],
                        "closed": src_counts["closed"],
                        "duration_ms": receipt.duration_ms,
                        "http_status": receipt.http_status,
                        "error_class": receipt.error_class,
                    }
                )

            # Skip global stale sweep on single-source debug runs (`--source`)
            if not source_filter:
                self.store.mark_stale_jobs(
                    self.settings.stale_after_hours,
                )

            if self.sources is None and not enabled_sources:
                logger.error("Zero enabled job sources available in ingestion.job_sources; marking run failed.")
                run_status = "failed"
            elif sources_failed == len(enabled_sources) and enabled_sources:
                run_status = "failed"
            elif sources_failed > 0 or sources_partial_errored > 0:
                run_status = "partial_failure"
            else:
                run_status = "succeeded"

            finished_at = datetime.now(timezone.utc)
            active_budget = self.llm_extractor.budget
            final_counts = {
                **totals,
                "llm_calls": active_budget.run_calls,
                "llm_tokens": active_budget.run_tokens,
            }
            self.store.finish_run(run_id, run_status, final_counts)
        except Exception as exc:
            active_budget = self.llm_extractor.budget
            self.store.finish_run(
                run_id,
                "failed",
                {**totals, "llm_calls": active_budget.run_calls, "llm_tokens": active_budget.run_tokens},
                error_summary=f"{type(exc).__name__}: {exc}"[:300],
            )
            raise

        return RunMetrics(
            run_id=run_id,
            mode=self.settings.run_mode,
            trigger_source=self.settings.trigger_source,
            status=run_status,
            started_at=started_at,
            finished_at=finished_at,
            duration_seconds=round((finished_at - started_at).total_seconds(), 3),
            boards_checked=discovery.boards_checked,
            active_boards_saved=discovery.active_boards_saved,
            sources_total=len(enabled_sources),
            sources_complete=sources_complete,
            sources_partial=sources_partial,
            sources_failed=sources_failed,
            fetched=totals["fetched"],
            new=totals["new"],
            changed=totals["changed"],
            unchanged=totals["unchanged"],
            quarantined=totals["quarantined"],
            closed=totals["closed"],
            duplicate_candidates=totals["duplicate_candidates"],
            llm_calls=active_budget.run_calls,
            llm_tokens=active_budget.run_tokens,
            per_source=per_source_summaries,
        )

    def _resolve_adapter(self, adapter_name: str) -> SourceAdapter:
        if self._adapters is not None:
            key = adapter_name.strip().lower()
            if key not in self._adapters:
                raise KeyError(f"Unknown source adapter: {adapter_name!r}")
            return self._adapters[key]
        return get_adapter(adapter_name)

    def _fetch_source_isolated(
        self, source: SourceConfig, max_jobs: int
    ) -> tuple[Optional[SourceAdapter], FetchReceipt]:
        try:
            adapter = self._resolve_adapter(source.adapter)
            return adapter, adapter.fetch(source, self.http, max_jobs=max_jobs)
        except Exception as exc:
            logger.error("Adapter failure for %s: %s", source.source_key, type(exc).__name__)
            return None, FetchReceipt(
                source_key=source.source_key,
                source_kind=source.source_kind,
                status="failed",
                is_complete_snapshot=False,
                error_class=type(exc).__name__,
                error_message=str(exc)[:300],
            )

    def _process_source_receipt(
        self,
        run_id: str,
        source: SourceConfig,
        adapter: Optional[SourceAdapter],
        receipt: FetchReceipt,
    ) -> Dict[str, int]:
        counts = {
            "new": 0,
            "changed": 0,
            "unchanged": 0,
            "quarantined": 0,
            "closed": 0,
            "duplicate_candidates": 0,
        }
        seen_source_listing_ids: Set[str] = set()
        # 1 SQL query preloads the entire source index (eliminates N+1 per-record DB roundtrips!)
        listing_index = self.store.load_source_listing_index(receipt.source_key) if receipt.records else None
        unchanged_refs: List[ExistingListingRef] = []
        # Lazy per-board company cache: queried at most ONCE per board (and ZERO times when all jobs are unchanged!)
        company_cache_loaded = False
        cached_company: Optional[CachedCompanyProfile] = None
        # Only reuse committed mappings within this locked source receipt.
        last_company_key = None
        last_company_id = None
        board_company_name: Optional[str] = None
        board_company_bio: Optional[str] = None

        for envelope in receipt.records:
            try:
                canonical_url = canonicalize_url(envelope.posting_url)
            except ValueError as exc:
                self.store.record_quarantine(
                    run_id=run_id,
                    source_key=envelope.source_key,
                    external_job_id=envelope.source_record_id,
                    canonical_url=envelope.posting_url[:200],
                    raw_hash=envelope.raw_hash,
                    reason_code="invalid_url",
                    reason_detail=str(exc),
                    policy_version=self.settings.policy_version,
                    payload_excerpt={"title": envelope.title_raw[:120]},
                )
                counts["quarantined"] += 1
                continue

            existing = (
                listing_index.lookup(envelope.source_record_id, canonical_url)
                if listing_index is not None
                else None
            )
            # Track existing listing as seen immediately so quarantine never causes false absence closure!
            if existing is not None:
                seen_source_listing_ids.add(existing.source_listing_id)

            if existing is not None and _is_unchanged_known(existing, envelope) and envelope.source_status == "open":
                # Catch open jobs whose application_deadline passed overnight without burning LLM tokens!
                if existing.active_state == "open" and is_deadline_passed(
                    envelope.application_deadline_raw or existing.application_deadline
                ):
                    if self.store.close_job_authoritatively(
                        run_id, existing.job_id, "application_deadline_passed"
                    ):
                        counts["closed"] += 1
                    continue
                unchanged_refs.append(existing)
                counts["unchanged"] += 1
                continue

            # Lazy detail fetch (e.g. SmartRecruiters /postings/{id}) runs ONLY for new or changed jobs!
            if adapter is not None:
                try:
                    envelope = adapter.enrich_envelope(envelope, source, self.http)
                except Exception as exc:
                    self.store.record_quarantine(
                        run_id=run_id,
                        source_key=envelope.source_key,
                        external_job_id=envelope.source_record_id,
                        canonical_url=canonical_url,
                        raw_hash=envelope.raw_hash,
                        reason_code="detail_fetch_failed",
                        reason_detail=f"{type(exc).__name__}: {exc}",
                        policy_version=self.settings.policy_version,
                        payload_excerpt={"title": envelope.title_raw[:120]},
                    )
                    counts["quarantined"] += 1
                    continue

            # Lazy company profile lookup: check `catalog.companies` ONCE per board before scraping/parsing company metadata!
            if not source.is_aggregator:
                if not company_cache_loaded:
                    cached_company = self.store.get_cached_company_profile(source.source_key)
                    if adapter is not None and (
                        cached_company is None or not cached_company.is_complete_for(source.source_key)
                    ):
                        board_company_name, board_company_bio = adapter.fetch_board_company_info(source, self.http)
                    company_cache_loaded = True

                comp_updates: Dict[str, object] = {}
                best_name = board_company_name
                if cached_company and is_slug_derived_name(best_name, source.source_key):
                    best_name = cached_company.canonical_name
                if (
                    best_name
                    and not is_slug_derived_name(best_name, source.source_key)
                    and is_slug_derived_name(envelope.company_raw, source.source_key)
                ):
                    comp_updates["company_raw"] = best_name
                if not envelope.company_website_raw and cached_company and cached_company.website_url:
                    comp_updates["company_website_raw"] = cached_company.website_url
                if not envelope.company_description_raw:
                    bio = (cached_company.description if cached_company else None) or board_company_bio
                    if bio:
                        comp_updates["company_description_raw"] = bio
                if not envelope.company_industry_raw and cached_company and cached_company.industry:
                    comp_updates["company_industry_raw"] = cached_company.industry
                if not envelope.company_size_raw and cached_company and cached_company.company_size_band:
                    comp_updates["company_size_raw"] = cached_company.company_size_band
                if comp_updates:
                    envelope = envelope.model_copy(update=comp_updates)

            try:
                normalized = normalize_raw_job(envelope)
            except Exception as exc:
                self.store.record_quarantine(
                    run_id=run_id,
                    source_key=envelope.source_key,
                    external_job_id=envelope.source_record_id,
                    canonical_url=canonical_url,
                    raw_hash=envelope.raw_hash,
                    reason_code="normalization_failed",
                    reason_detail=f"{type(exc).__name__}: {exc}",
                    policy_version=self.settings.policy_version,
                    payload_excerpt={"title": envelope.title_raw[:120], "company": envelope.company_raw[:120]},
                )
                counts["quarantined"] += 1
                continue

            # Evaluate authoritative deadline expiry BEFORE LLM & commit so dead postings never burn LLM tokens or upsert-then-deactivate
            deadline_expired = is_deadline_passed(normalized.application_deadline)
            if deadline_expired:
                normalized.source_status = "closed"

            decision = evaluate_completeness(normalized)
            if normalized.source_status != "closed" and decision.needs_llm and self.llm_extractor.enabled:
                try:
                    normalized = self.llm_extractor.extract_and_merge(
                        normalized, decision.missing_semantic_groups
                    )
                except LLMExtractionValidationError as exc:
                    self.store.record_quarantine(
                        run_id=run_id,
                        source_key=envelope.source_key,
                        external_job_id=envelope.source_record_id,
                        canonical_url=canonical_url,
                        raw_hash=envelope.raw_hash,
                        reason_code="llm_validation_failed",
                        reason_detail=str(exc),
                        policy_version=decision.policy_version,
                        payload_excerpt={"title": normalized.title[:120], "missing": decision.missing_semantic_groups},
                    )
                    counts["quarantined"] += 1
                    continue
                except LLMBudgetExceededError:
                    logger.warning("LLM budget reached; continuing with deterministic canonical record.")
                except Exception as exc:
                    self.store.record_quarantine(
                        run_id=run_id,
                        source_key=envelope.source_key,
                        external_job_id=envelope.source_record_id,
                        canonical_url=canonical_url,
                        raw_hash=envelope.raw_hash,
                        reason_code="llm_extraction_error",
                        reason_detail=type(exc).__name__,
                        policy_version=decision.policy_version,
                        payload_excerpt={"title": normalized.title[:120]},
                    )
                    counts["quarantined"] += 1
                    continue

            close_reason = (
                "application_deadline_passed"
                if deadline_expired
                else ("source_marked_closed" if normalized.source_status == "closed" else None)
            )

            company_key = (
                normalized.source_key, normalized.company_external_id, normalized.company_name,
                normalized.company_website_url, normalized.company_description, normalized.company_industry,
                normalized.company_size_band, normalized.company_email, normalized.company_phone,
                normalized.company_headquarters,
            )
            try:
                outcome = self.store.commit_job(
                    run_id=run_id,
                    record=normalized,
                    raw_payload=envelope.raw_payload,
                    existing=existing,
                    existing_checked=True,
                    resolved_company_id=last_company_id if company_key == last_company_key else None,
                    close_reason=close_reason,
                )
            except Exception as exc:
                self.store.record_quarantine(
                    run_id=run_id,
                    source_key=envelope.source_key,
                    external_job_id=envelope.source_record_id,
                    canonical_url=canonical_url,
                    raw_hash=envelope.raw_hash,
                    reason_code="commit_failed",
                    reason_detail=f"{type(exc).__name__}: {exc}",
                    policy_version=self.settings.policy_version,
                    payload_excerpt={"title": normalized.title[:120]},
                )
                counts["quarantined"] += 1
                continue

            if outcome.company_id and not source.is_aggregator:
                last_company_key, last_company_id = company_key, outcome.company_id
            seen_source_listing_ids.add(outcome.source_listing_id)
            counts[outcome.action] += 1
            counts["duplicate_candidates"] += outcome.duplicate_candidates_recorded

            # Immediately memoize company metadata discovered on Job #1 so Jobs #2..#N skip re-scanning!
            if not source.is_aggregator and (
                cached_company is None or not cached_company.is_complete_for(source.source_key)
            ):
                cached_company = CachedCompanyProfile(
                    company_id=cached_company.company_id if cached_company else "",
                    canonical_name=normalized.company_name,
                    website_url=(cached_company.website_url if cached_company else None)
                    or normalized.company_website_url,
                    normalized_domain=(cached_company.normalized_domain if cached_company else None)
                    or normalized.company_normalized_domain,
                    description=(cached_company.description if cached_company else None)
                    or normalized.company_description,
                    industry=(cached_company.industry if cached_company else None) or normalized.company_industry,
                    company_size_band=(cached_company.company_size_band if cached_company else None)
                    or normalized.company_size_band,
                )

            new_state = "closed" if normalized.source_status == "closed" else "open"
            if new_state == "closed" and (existing is None or existing.active_state != "closed"):
                counts["closed"] += 1

            # Keep in-memory index fresh so duplicate rows within the same source batch never collide
            if listing_index is not None:
                ref = ExistingListingRef(
                    source_listing_id=outcome.source_listing_id,
                    job_id=outcome.job_id,
                    current_revision_id=outcome.revision_id,
                    raw_content_hash=envelope.raw_hash,
                    etag=envelope.etag,
                    source_updated_at=envelope.updated_at,
                    active_state=new_state,
                    verified_on_ats=normalized.verified_on_ats,
                    is_aggregator=normalized.is_aggregator,
                    application_deadline=normalized.application_deadline,
                )
                if envelope.source_record_id:
                    listing_index.by_external_id[envelope.source_record_id] = ref
                listing_index.by_canonical_url[canonical_url] = ref

        # 1 batched DB update for all unchanged listings in this source (instead of N separate sessions!)
        if unchanged_refs:
            self.store.bulk_touch_unchanged_listings(unchanged_refs, run_id)

        closed_ids = apply_snapshot_expiry(
            self.store,
            run_id=run_id,
            receipt=receipt,
            seen_source_listing_ids=seen_source_listing_ids,
            missing_runs_threshold=self.settings.missing_runs_before_close,
        )
        counts["closed"] += len(closed_ids)
        return counts
