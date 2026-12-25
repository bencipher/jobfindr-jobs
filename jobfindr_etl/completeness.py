"""Deterministic field-completeness gate for automatic weak-structure LLM fallback.

Design guardrails:
- Structured ATS/feed records with important semantic facts already extracted SKIP the LLM.
- Missing optional fields (salary, languages, working_hours, deadline, benefits) NEVER alone
  trigger the LLM.
- Unchanged records NEVER reach this gate.
- Only new or materially changed weakly structured records missing important semantic facts
  (occupation/role, work_mode, allowed-work geography, experience_level, or unstructured
  visa/authorization cues) route to one structured-output LLM pass.
"""

from __future__ import annotations

import re
from dataclasses import dataclass, field
from typing import List

from .schemas import LocationStatus, NormalizedJobRecord, WorkMode

COMPLETENESS_POLICY_VERSION = "completeness.2026.12.v1"

_AMBIGUOUS_AUTH_CUE = re.compile(
    r"\b(visa|sponsor|sponsorship|work\s+permit|work\s+authorization|eligible\s+to\s+work|relocat)\b",
    re.IGNORECASE,
)


@dataclass(frozen=True)
class CompletenessDecision:
    needs_llm: bool
    missing_semantic_groups: List[str] = field(default_factory=list)
    policy_version: str = COMPLETENESS_POLICY_VERSION


def evaluate_completeness(record: NormalizedJobRecord) -> CompletenessDecision:
    """Deterministically decide whether a new/changed record needs one-pass LLM fallback."""
    # Require enough description text for an LLM call to have real evidence
    if len(record.description_text.strip()) < 80:
        return CompletenessDecision(needs_llm=False, missing_semantic_groups=[])

    missing: List[str] = []

    if record.occupation_category == "uncategorized":
        missing.append("occupation_category")

    if record.work_mode == WorkMode.UNKNOWN:
        missing.append("work_mode")

    if record.geography.location_status != LocationStatus.PARSED:
        missing.append("allowed_work_geography")

    if record.experience_level is None:
        missing.append("experience_level")

    # Ambiguous visa/authorization language in text without deterministic resolution
    if (
        record.geography.visa_or_authorization_required is None
        and record.geography.sponsorship_available is None
        and _AMBIGUOUS_AUTH_CUE.search(record.description_text)
    ):
        missing.append("visa_or_sponsorship")

    # Weakly structured postings lacking BOTH requirements and skills
    if not record.requirements and not record.skills:
        missing.append("requirements_and_skills")

    # Trigger rules:
    # - Always trigger if geography is unresolved OR visa/sponsorship text is ambiguous
    # - Or if 2+ other important semantic groups remain missing after deterministic parsing
    # Note: optional fields (salary, deadline, hours, languages, benefits) are NEVER checked here.
    high_priority_missing = any(
        g in {"allowed_work_geography", "visa_or_sponsorship"} for g in missing
    )
    needs_llm = high_priority_missing or len(missing) >= 2

    return CompletenessDecision(
        needs_llm=needs_llm,
        missing_semantic_groups=missing,
        policy_version=COMPLETENESS_POLICY_VERSION,
    )
