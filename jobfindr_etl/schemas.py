"""Canonical data contracts, provenance models, and run metrics."""

from __future__ import annotations

from datetime import datetime, timezone
from enum import Enum
import hashlib
import json
import re
from typing import Any, Dict, List, Literal, Optional

from pydantic import BaseModel, Field, field_validator

_HASH_WS_RE = re.compile(r"\s+")


class ActiveState(str, Enum):
    OPEN = "open"
    CLOSED = "closed"
    STALE = "stale"
    VERIFICATION_FAILED = "verification_failed"
    UNCERTAIN = "uncertain"
    QUARANTINED = "quarantined"


class WorkMode(str, Enum):
    REMOTE = "remote"
    HYBRID = "hybrid"
    ONSITE = "onsite"
    UNKNOWN = "unknown"


class LocationStatus(str, Enum):
    PARSED = "parsed"
    AMBIGUOUS = "ambiguous"
    UNKNOWN = "unknown"


class V0ExperienceLevel(str, Enum):
    """Experience levels exposed to V0 clients."""

    INTERN = "Intern"
    ENTRY = "Entry"
    MIDDLE = "Middle"
    MIDDLE_TO_SENIOR = "Middle to Senior"
    SENIOR = "Senior"
    EXECUTIVE = "Executive"


class FieldProvenance(BaseModel):
    method: Literal["source", "rule", "llm", "human"]
    evidence: Optional[str] = None
    extractor_version: str
    model_id: Optional[str] = None
    prompt_schema_version: Optional[str] = None


class SourceConfig(BaseModel):
    source_key: str
    adapter: str
    source_kind: Literal["ats", "feed", "discovery"] = "ats"
    enabled: bool = True
    board_token: Optional[str] = None
    feed_url: Optional[str] = None
    company_name: Optional[str] = None
    company_website: Optional[str] = None
    is_aggregator: bool = False
    max_pages: int = 5
    max_response_bytes: int = 15 * 1024 * 1024
    timeout_seconds: float = 15.0
    min_request_interval_seconds: float = 0.5
    terms_status: str = "unreviewed"


class RawJobEnvelope(BaseModel):
    """Common source-adapter output envelope before normalization."""

    source_key: str
    adapter: str
    source_record_id: Optional[str] = None
    company_raw: str
    company_external_id: Optional[str] = None
    company_website_raw: Optional[str] = None
    company_description_raw: Optional[str] = None
    company_industry_raw: Optional[str] = None
    company_size_raw: Optional[str] = None
    company_email_raw: Optional[str] = None
    company_phone_raw: Optional[str] = None
    title_raw: str
    location_raw: Optional[str] = None
    country_code_hint: Optional[str] = None
    description_html: Optional[str] = None
    description_raw: str = ""
    posting_url: str
    application_url: str
    source_category: Optional[str] = None
    department_raw: Optional[str] = None
    commitment_raw: Optional[str] = None
    employment_type_raw: Optional[str] = None
    experience_raw: Optional[str] = None
    salary_raw: Optional[str] = None
    salary_min: Optional[float] = None
    salary_max: Optional[float] = None
    salary_currency: Optional[str] = None
    salary_period: Optional[str] = None
    tags_raw: List[str] = Field(default_factory=list)
    work_mode_hint: Optional[str] = None
    application_deadline_raw: Optional[str] = None
    posted_at: Optional[datetime] = None
    updated_at: Optional[datetime] = None
    etag: Optional[str] = None
    fetched_at: datetime = Field(default_factory=lambda: datetime.now(timezone.utc))
    raw_hash: str
    source_status: Literal["open", "closed"] = "open"
    source_evidence: List[str] = Field(default_factory=list)
    is_aggregator: bool = False
    verified_on_ats: bool = False
    raw_payload: Dict[str, Any] = Field(default_factory=dict)


class FetchReceipt(BaseModel):
    """Per-source fetch completeness receipt governing conservative expiry."""

    source_key: str
    source_kind: Literal["ats", "feed", "discovery"]
    status: Literal["complete", "partial", "failed", "skipped"]
    is_complete_snapshot: bool
    records: List[RawJobEnvelope] = Field(default_factory=list)
    fetched_count: int = 0
    pages_fetched: int = 0
    truncated: bool = False
    duration_ms: int = 0
    http_status: Optional[int] = None
    error_class: Optional[str] = None
    error_message: Optional[str] = None


class GeographyFacts(BaseModel):
    work_locations: List[str] = Field(default_factory=list)
    allowed_work_countries: List[str] = Field(default_factory=list)
    # Distinct scope labels: "africa" and "emea" are NEVER merged as synonyms.
    allowed_work_regions: List[str] = Field(default_factory=list)
    excluded_countries: List[str] = Field(default_factory=list)
    global_remote: bool = False
    location_status: LocationStatus = LocationStatus.UNKNOWN
    nigeria_applicable: bool = False
    africa_applicable: bool = False
    emea_applicable: bool = False
    # Conservative visa/authorization signals:
    # None = not explicitly stated (never infer from country alone).
    visa_or_authorization_required: Optional[bool] = None
    sponsorship_available: Optional[bool] = None
    relocation_supported: Optional[bool] = None
    evidence: List[str] = Field(default_factory=list)


class NormalizedJobRecord(BaseModel):
    """Canonical normalized job + company facts ready for persistence."""

    # Source identity
    source_key: str
    adapter: str
    source_record_id: Optional[str] = None
    canonical_source_job_url: str
    private_application_url: str
    is_aggregator: bool = False
    verified_on_ats: bool = False
    aggregator_employer_name: Optional[str] = None
    etag: Optional[str] = None
    source_posted_at: Optional[datetime] = None
    source_updated_at: Optional[datetime] = None
    raw_content_hash: str
    normalized_content_hash: str

    # Company facts
    company_name: str
    company_normalized_name: str
    company_external_id: str
    company_website_url: Optional[str] = None
    company_normalized_domain: Optional[str] = None
    company_description: Optional[str] = None
    company_industry: Optional[str] = None
    company_size_band: Optional[str] = None
    company_headquarters: List[str] = Field(default_factory=list)
    company_email: Optional[str] = None
    company_phone: Optional[str] = None

    # Display content
    title: str
    summary: Optional[str] = None
    description_html: Optional[str] = None
    description_text: str
    responsibilities: List[str] = Field(default_factory=list)
    requirements: List[str] = Field(default_factory=list)
    preferred_qualifications: List[str] = Field(default_factory=list)
    skills: List[str] = Field(default_factory=list)
    languages: List[str] = Field(default_factory=list)

    # Occupation taxonomy
    occupation_category: str = "uncategorized"
    role_family: Optional[str] = None
    specialization_tags: List[str] = Field(default_factory=list)
    source_category: Optional[str] = None
    taxonomy_version: str = "2026.12.v1"
    is_tech_role: bool = False

    # Role / work
    experience_level: Optional[V0ExperienceLevel] = None
    experience_years_min: Optional[int] = None
    experience_years_max: Optional[int] = None
    employment_type: Optional[str] = None
    commitment_type: Optional[str] = None
    work_mode: WorkMode = WorkMode.UNKNOWN

    # Geography & authorization
    geography: GeographyFacts = Field(default_factory=GeographyFacts)

    # Compensation & timing
    salary_min: Optional[float] = None
    salary_max: Optional[float] = None
    salary_currency: Optional[str] = None
    salary_period: Optional[str] = None
    salary_display: Optional[str] = None
    application_deadline: Optional[str] = None
    working_hours: Optional[str] = None
    timezone: Optional[str] = None
    benefits: List[str] = Field(default_factory=list)

    # Lifecycle & provenance
    source_status: Literal["open", "closed"] = "open"
    extraction_method: Literal["deterministic", "deterministic+llm"] = "deterministic"
    model_id: Optional[str] = None
    prompt_schema_version: Optional[str] = None
    field_provenance: Dict[str, FieldProvenance] = Field(default_factory=dict)

    @field_validator("title", "company_name", "canonical_source_job_url", "private_application_url")
    @classmethod
    def _must_be_non_empty(cls, value: str) -> str:
        cleaned = value.strip()
        if not cleaned:
            raise ValueError("Field must be non-empty.")
        return cleaned

    def compute_normalized_hash(self) -> str:
        """Deterministic canonical fingerprint covering all display, semantic, geography, visa, salary, and deadline facts."""
        canonical_obj = {
            "title": self.title.strip().lower(),
            "company": self.company_name.strip(),
            "company_website": self.company_website_url,
            "company_description": self.company_description,
            "locations": [w.strip().lower() for w in self.geography.work_locations],
            "desc": _HASH_WS_RE.sub(" ", self.description_text).strip().lower(),
            "salary": (self.salary_display or "").strip().lower(),
            "sal_min": self.salary_min,
            "sal_max": self.salary_max,
            "sal_curr": self.salary_currency,
            "sal_per": self.salary_period,
            "apply_url": self.private_application_url.strip(),
            "cat": self.occupation_category,
            "fam": self.role_family,
            "tags": sorted(t.lower() for t in self.specialization_tags),
            "tech": self.is_tech_role,
            "exp": self.experience_level.value if self.experience_level else None,
            "yr_min": self.experience_years_min,
            "yr_max": self.experience_years_max,
            "emp_type": self.employment_type,
            "commit": self.commitment_type,
            "wm": self.work_mode.value,
            "deadline": self.application_deadline,
            "hours": self.working_hours,
            "tz": self.timezone,
            "langs": sorted(lang.lower() for lang in self.languages),
            "cc": sorted(self.geography.allowed_work_countries),
            "rg": sorted(self.geography.allowed_work_regions),
            "ex": sorted(self.geography.excluded_countries),
            "gl": self.geography.global_remote,
            "ng": self.geography.nigeria_applicable,
            "af": self.geography.africa_applicable,
            "em": self.geography.emea_applicable,
            "vr": self.geography.visa_or_authorization_required,
            "sp": self.geography.sponsorship_available,
            "rl": self.geography.relocation_supported,
            "sk": sorted(s.lower() for s in self.skills),
            "req": [r.strip().lower() for r in self.requirements],
            "res": [r.strip().lower() for r in self.responsibilities],
            "pref": [p.strip().lower() for p in self.preferred_qualifications],
            "ben": [b.strip().lower() for b in self.benefits],
        }
        serialized = json.dumps(canonical_obj, sort_keys=True, ensure_ascii=False)
        return hashlib.sha256(serialized.encode("utf-8")).hexdigest()

    def refresh_content_hash(self) -> NormalizedJobRecord:
        self.normalized_content_hash = self.compute_normalized_hash()
        return self


class RunMetrics(BaseModel):
    run_id: str
    mode: str
    trigger_source: str
    status: Literal["succeeded", "partial_failure", "failed"]
    started_at: datetime
    finished_at: datetime
    duration_seconds: float
    boards_checked: int = 0
    active_boards_saved: int = 0
    sources_total: int = 0
    sources_complete: int = 0
    sources_partial: int = 0
    sources_failed: int = 0
    fetched: int = 0
    new: int = 0
    changed: int = 0
    unchanged: int = 0
    quarantined: int = 0
    closed: int = 0
    duplicate_candidates: int = 0
    llm_calls: int = 0
    llm_tokens: int = 0
    per_source: List[Dict[str, Any]] = Field(default_factory=list)
