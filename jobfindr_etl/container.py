"""Composition root (Dependency Injection container) for Jobfindr ETL.

Single place where concrete adapters (`SQLAlchemyCanonicalStore`,
`PydanticAIJobExtractionAdapter` / `NoopJobExtractionAdapter`,
`BoundedHttpClient`, and `LeadDiscoveryProvider`s) are wired from `ETLSettings`
and injected into `JobfindrPipeline`.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import List, Optional, Sequence

from .adapters import BoundedHttpClient
from .adapters.llm import NoopJobExtractionAdapter, PydanticAIJobExtractionAdapter
from .config import ETLSettings
from .discovery import (
    BraveSearchLeadProvider,
    DiscoverySummary,
    HNAlgoliaLeadProvider,
    LeadDiscoveryProvider,
    RobotsSitemapLeadProvider,
    run_board_discovery,
)
from .pipeline import JobfindrPipeline
from .ports.llm import JobExtractionPort, LLMBudgetTracker
from .schemas import SourceConfig
from .store import CanonicalStore, make_postgres_store, make_sqlite_store


@dataclass
class AppContainer:
    settings: ETLSettings
    store: CanonicalStore
    http_client: BoundedHttpClient
    llm_extractor: JobExtractionPort
    lead_providers: Sequence[LeadDiscoveryProvider] = field(default_factory=tuple)

    def build_pipeline(self, sources: Optional[List[SourceConfig]] = None) -> JobfindrPipeline:
        return JobfindrPipeline(
            settings=self.settings,
            store=self.store,
            http_client=self.http_client,
            llm_extractor=self.llm_extractor,
            sources=sources,
            lead_providers=self.lead_providers,
        )

    def run_lead_discovery(self, *, max_probes: Optional[int] = None) -> DiscoverySummary:
        """Single DRY discovery coordinator shared by CLI `discover` and pipeline runs."""
        probes = self.settings.max_discovered_boards_per_run if max_probes is None else max(0, max_probes)
        return run_board_discovery(self.lead_providers, self.store, self.http_client, max_probes=probes)

    def close(self) -> None:
        self.http_client.close()
        self.store.close()


def build_llm_adapter(settings: ETLSettings) -> JobExtractionPort:
    """Create the single configured `JobExtractionPort` adapter (swappable via `settings.llm_model`)."""
    budget = LLMBudgetTracker(
        max_calls_per_run=settings.llm_max_calls_per_run,
        max_calls_per_month=settings.llm_max_calls_per_month,
        max_tokens_per_run=settings.llm_max_tokens_per_run,
    )
    if not settings.llm_enabled:
        return NoopJobExtractionAdapter(budget=budget)

    return PydanticAIJobExtractionAdapter(
        model=settings.llm_model,
        budget=budget,
        timeout_seconds=settings.llm_timeout_seconds,
        reasoning_effort=settings.llm_reasoning_effort,
    )


def build_lead_providers(settings: ETLSettings) -> List[LeadDiscoveryProvider]:
    """Assemble pluggable automatic ATS board discovery providers (zero hardcoded companies)."""
    if not settings.enable_ats_discovery:
        return []
    providers: List[LeadDiscoveryProvider] = [
        HNAlgoliaLeadProvider(),
        RobotsSitemapLeadProvider(),
    ]
    if settings.brave_search_api_key:
        providers.append(BraveSearchLeadProvider(api_key=settings.brave_search_api_key))
    return providers


def build_canonical_store(settings: ETLSettings) -> CanonicalStore:
    if settings.canonical_db_url:
        return make_postgres_store(settings.canonical_db_url)
    if settings.sqlite_fallback_path:
        return make_sqlite_store(settings.sqlite_fallback_path)
    raise RuntimeError(
        "No canonical database configured. Set POSTGRES_URI (production) "
        "or JOBFINDR_SQLITE_PATH (local dry-run/verification)."
    )


def build_container(
    settings: ETLSettings,
    *,
    store: Optional[CanonicalStore] = None,
    http_client: Optional[BoundedHttpClient] = None,
    llm_extractor: Optional[JobExtractionPort] = None,
    lead_providers: Optional[Sequence[LeadDiscoveryProvider]] = None,
) -> AppContainer:
    """Assemble and wire all ETL dependencies via constructor injection."""
    resolved_store = store or build_canonical_store(settings)
    resolved_http = http_client or BoundedHttpClient(user_agent=settings.http_user_agent)
    resolved_llm = llm_extractor or build_llm_adapter(settings)
    resolved_leads = lead_providers if lead_providers is not None else build_lead_providers(settings)

    return AppContainer(
        settings=settings,
        store=resolved_store,
        http_client=resolved_http,
        llm_extractor=resolved_llm,
        lead_providers=resolved_leads,
    )
