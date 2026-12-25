"""Configuration loader for Jobfindr ETL with safe secret redaction."""

from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path
from typing import Optional

from dotenv import load_dotenv


@dataclass(frozen=True)
class ETLSettings:
    """Runtime settings loaded from environment variables."""

    # Storage backends
    canonical_db_url: Optional[str] = None
    sqlite_fallback_path: Optional[str] = None

    # Source registry, discovery & execution mode
    # Optional manual seed JSON override; None by default because ingestion.job_sources in PostgreSQL
    # is populated automatically by ATS discovery and serves as the sole runtime source of truth.
    sources_config_path: Optional[str] = None
    run_mode: str = "daily"  # "backfill" | "daily"
    trigger_source: str = "manual"  # "schedule" | "manual" | "replay"
    enable_ats_discovery: bool = True
    max_discovered_boards_per_run: int = 25
    brave_search_api_key: Optional[str] = None
    max_jobs_per_source: int = 500
    max_total_jobs_per_run: int = 10_000
    http_user_agent: str = "JobfindrETL/0.2 (+https://jobfindr.ng)"

    # Conservative expiry & staleness thresholds
    missing_runs_before_close: int = 2
    stale_after_hours: int = 72

    # PydanticAI weak-structure fallback controls (swappable via single model string)
    llm_enabled: bool = False
    llm_model: str = "openai-responses:gpt-5-nano"
    llm_reasoning_effort: str = "minimal"
    llm_max_calls_per_run: int = 200
    llm_max_calls_per_month: int = 2_000
    llm_max_tokens_per_run: int = 400_000
    llm_timeout_seconds: float = 30.0


    # Operational policy versions
    schema_version: str = "canonical.v1"
    policy_version: str = "etl.2026.12.v2"

    def safe_summary(self) -> dict:
        """Return a redacted configuration summary safe for logs and diagnostics."""
        return {
            "run_mode": self.run_mode,
            "trigger_source": self.trigger_source,
            "sources_config_path": self.sources_config_path,
            "enable_ats_discovery": self.enable_ats_discovery,
            "max_discovered_boards_per_run": self.max_discovered_boards_per_run,
            "brave_search_configured": bool(self.brave_search_api_key),
            "canonical_db_configured": bool(self.canonical_db_url),
            "sqlite_fallback_path": self.sqlite_fallback_path,
            "llm_enabled": self.llm_enabled,
            "llm_model": self.llm_model,
            "llm_reasoning_effort": self.llm_reasoning_effort,
            "llm_max_calls_per_run": self.llm_max_calls_per_run,
            "llm_max_calls_per_month": self.llm_max_calls_per_month,
            "llm_max_tokens_per_run": self.llm_max_tokens_per_run,
            "missing_runs_before_close": self.missing_runs_before_close,
            "stale_after_hours": self.stale_after_hours,
            "max_total_jobs_per_run": self.max_total_jobs_per_run,
        }


def _env_bool(name: str, default: bool) -> bool:
    raw = os.environ.get(name)
    if raw is None:
        return default
    return raw.strip().lower() in {"1", "true", "yes", "on"}


def _env_int(name: str, default: int) -> int:
    raw = os.environ.get(name)
    if raw is None or not raw.strip():
        return default
    return int(raw.strip())


def load_settings(load_dotenv_file: bool = True) -> ETLSettings:
    """Load runtime configuration from environment without logging secrets."""
    if load_dotenv_file:
        load_dotenv(override=False)

    raw_sources_cfg = (os.environ.get("JOBFINDR_SOURCES_CONFIG") or "").strip() or None

    return ETLSettings(
        canonical_db_url=os.environ.get("POSTGRES_URI"),
        sqlite_fallback_path=os.environ.get("JOBFINDR_SQLITE_PATH"),
        sources_config_path=raw_sources_cfg,
        run_mode=os.environ.get("JOBFINDR_RUN_MODE", "daily").strip().lower(),
        trigger_source=os.environ.get("JOBFINDR_TRIGGER_SOURCE", "manual").strip().lower(),
        enable_ats_discovery=_env_bool("JOBFINDR_ENABLE_ATS_DISCOVERY", True),
        max_discovered_boards_per_run=_env_int("JOBFINDR_MAX_DISCOVERED_BOARDS_PER_RUN", 25),
        brave_search_api_key=os.environ.get("BRAVE_SEARCH_API_KEY") or None,
        max_jobs_per_source=_env_int("JOBFINDR_MAX_JOBS_PER_SOURCE", 500),
        max_total_jobs_per_run=_env_int("JOBFINDR_MAX_TOTAL_JOBS_PER_RUN", 10_000),
        missing_runs_before_close=_env_int("JOBFINDR_MISSING_RUNS_BEFORE_CLOSE", 2),
        stale_after_hours=_env_int("JOBFINDR_STALE_AFTER_HOURS", 72),
        llm_enabled=_env_bool("JOBFINDR_LLM_ENABLED", False),
        llm_model=os.environ.get("JOBFINDR_LLM_MODEL", "openai-responses:gpt-5-nano").strip(),
        llm_reasoning_effort=os.environ.get("JOBFINDR_LLM_REASONING_EFFORT", "minimal").strip().lower(),
        llm_max_calls_per_run=_env_int("JOBFINDR_LLM_MAX_CALLS_PER_RUN", 200),
        llm_max_calls_per_month=_env_int("JOBFINDR_LLM_MAX_CALLS_PER_MONTH", 2_000),
        llm_max_tokens_per_run=_env_int("JOBFINDR_LLM_MAX_TOKENS_PER_RUN", 400_000),
        llm_timeout_seconds=float(_env_int("JOBFINDR_LLM_TIMEOUT_SECONDS", 30)),
    )
