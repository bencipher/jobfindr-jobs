"""Versioned, extensible occupation taxonomy (single source of truth).

Global remote jobs across all permitted occupations are retained.
`is_tech_role` is strictly a derived tag, never an ingestion filter.
Unknown/unmatched roles remain `uncategorized` with `source_category` preserved.
"""

from __future__ import annotations

import re
from dataclasses import dataclass
from typing import Iterable, List, Optional, Tuple

TAXONOMY_VERSION = "2026.12.v2"

TECH_CATEGORIES = frozenset({"technology", "data_analytics", "security_it"})

# Ordered from most specific role family to broader catch-alls so
# "Recruiter, Engineering" or "Data Engineer" are NOT swallowed by broad "engineering".
_CATEGORY_RULES: Tuple[Tuple[str, str, Tuple[str, ...]], ...] = (
    (
        "data_analytics",
        "data_and_analytics",
        (
            r"\bdata scientist\b",
            r"\bdata engineer\b",
            r"\bdata analyst\b",
            r"\banalytics engineer\b",
            r"\bbusiness intelligence\b",
            r"\bbi analyst\b",
            r"\bml engineer\b",
            r"\bmachine learning\b",
            r"\bai engineer\b",
        ),
    ),
    (
        "security_it",
        "security_and_it",
        (
            r"\bcybersecurity\b",
            r"\bsecurity engineer\b",
            r"\binformation security\b",
            r"\bappsec\b",
            r"\bit support\b",
            r"\bsystems administrator\b",
            r"\bnetwork engineer\b",
        ),
    ),
    (
        "product",
        "product_management",
        (
            r"\bproduct manager\b",
            r"\bproduct owner\b",
            r"\btechnical product\b",
            r"\bproduct operations\b",
        ),
    ),
    (
        "hr_recruiting",
        "people_and_recruiting",
        (
            r"\brecruiter\b",
            r"\btalent acquisition\b",
            r"\bpeople operations\b",
            r"\bhuman resources\b",
            r"\bhr manager\b",
            r"\bhrbp\b",
        ),
    ),
    (
        "design",
        "design_and_ux",
        (
            r"\bproduct designer\b",
            r"\bux designer\b",
            r"\bui/ux\b",
            r"\bui designer\b",
            r"\bgraphic designer\b",
            r"\bbrand designer\b",
            r"\bux researcher\b",
            r"\bdesigner\b",
        ),
    ),
    (
        "customer_support",
        "customer_support_and_success",
        (
            r"\bcustomer support\b",
            r"\bcustomer success\b",
            r"\btechnical support\b",
            r"\bclient support\b",
            r"\bhelp desk\b",
            r"\bsupport specialist\b",
            r"\bcustomer service\b",
            r"\bcustomer experience\b",
        ),
    ),
    (
        "sales",
        "sales_and_business_development",
        (
            r"\baccount executive\b",
            r"\bsales development\b",
            r"\bbusiness development\b",
            r"\bsdr\b",
            r"\bbdr\b",
            r"\btelemarketing\b",
            r"\btelemarketer\b",
            r"\binside sales\b",
            r"\bsales representative\b",
            r"\bsales manager\b",
            r"\brevenue operations\b",
            r"\bsales\b",
        ),
    ),
    (
        "marketing",
        "marketing_and_growth",
        (
            r"\bmarketing\b",
            r"\bgrowth manager\b",
            r"\bseo\b",
            r"\bpaid acquisition\b",
            r"\bperformance marketing\b",
            r"\bdemand generation\b",
            r"\bsocial media\b",
            r"\bbrand manager\b",
        ),
    ),
    (
        "virtual_assistance",
        "virtual_and_executive_assistance",
        (
            r"\bvirtual assistant\b",
            r"\bexecutive assistant\b",
            r"\badministrative assistant\b",
            r"\bpersonal assistant\b",
            r"\bdata entry\b",
        ),
    ),
    (
        "finance",
        "finance_and_accounting",
        (
            r"\baccountant\b",
            r"\baccounting\b",
            r"\bfinancial analyst\b",
            r"\bbookkeeper\b",
            r"\bpayroll\b",
            r"\bcontroller\b",
            r"\bfp&a\b",
            r"\bfinance\b",
        ),
    ),
    (
        "legal_compliance",
        "legal_and_compliance",
        (
            r"\blegal counsel\b",
            r"\bparalegal\b",
            r"\bcompliance\b",
            r"\bprivacy officer\b",
            r"\bcontract manager\b",
            r"\battorney\b",
        ),
    ),
    (
        "content_writing",
        "content_and_writing",
        (
            r"\btechnical writer\b",
            r"\bcopywriter\b",
            r"\bcontent writer\b",
            r"\beditor\b",
            r"\bjournalist\b",
            r"\btranslator\b",
        ),
    ),
    (
        "education",
        "education_and_training",
        (
            r"\binstructor\b",
            r"\bcurriculum\b",
            r"\bteacher\b",
            r"\btutor\b",
            r"\blearning and development\b",
            r"\btrainer\b",
        ),
    ),
    (
        "operations",
        "business_operations",
        (
            r"\boperations manager\b",
            r"\boperations specialist\b",
            r"\boperations analyst\b",
            r"\bproject manager\b",
            r"\bprogram manager\b",
            r"\bsupply chain\b",
            r"\blogistics\b",
            r"\bchief of staff\b",
            r"\boperations\b",
        ),
    ),
    (
        "technology",
        "software_engineering",
        (
            r"\bsoftware engineer\b",
            r"\bbackend\b",
            r"\bfrontend\b",
            r"\bfull[\s-]?stack\b",
            r"\bdevops\b",
            r"\bsre\b",
            r"\bsite reliability\b",
            r"\bplatform engineer\b",
            r"\bmobile engineer\b",
            r"\bios developer\b",
            r"\bandroid developer\b",
            r"\bqa engineer\b",
            r"\bquality assurance\b",
            r"\bcloud engineer\b",
            r"\binfrastructure engineer\b",
            r"\bweb developer\b",
            r"\bsystems engineer\b",
            r"\bembedded engineer\b",
            r"\bdeveloper\b",
            r"\bengineer\b",
            r"\bengineering\b",
        ),
    ),
)

# Single source of truth for allowed occupation categories (reused by LLM port)
OCCUPATION_CATEGORIES = frozenset({cat for cat, _, _ in _CATEGORY_RULES} | {"uncategorized"})

# Pre-compiled category patterns avoid re._cache thrashing across 10k-job backfills
_COMPILED_CATEGORY_RULES: Tuple[Tuple[str, str, re.Pattern[str]], ...] = tuple(
    (category, family, re.compile("|".join(f"(?:{p})" for p in patterns)))
    for category, family, patterns in _CATEGORY_RULES
)

# Note: intentionally uses "golang" (not bare "go") to prevent false matches on English verb "go".
_COMMON_SKILLS = (
    "python",
    "typescript",
    "javascript",
    "react",
    "node.js",
    "golang",
    "rust",
    "java",
    "kotlin",
    "swift",
    "sql",
    "postgresql",
    "aws",
    "gcp",
    "azure",
    "docker",
    "kubernetes",
    "terraform",
    "graphql",
    "django",
    "fastapi",
    "next.js",
    "figma",
    "salesforce",
    "hubspot",
    "zendesk",
    "intercom",
    "excel",
    "quickbooks",
    "seo",
    "google analytics",
    "jira",
    "notion",
    "slack",
)

# Single compiled alternation regex (longest first) for O(1) scan per job
_COMMON_SKILLS_RE = re.compile(
    r"(?<![a-z0-9])("
    + "|".join(re.escape(skill) for skill in sorted(_COMMON_SKILLS, key=len, reverse=True))
    + r")(?![a-z0-9])"
)


@dataclass(frozen=True)
class OccupationResult:
    occupation_category: str
    role_family: Optional[str]
    specialization_tags: List[str]
    is_tech_role: bool
    taxonomy_version: str = TAXONOMY_VERSION
    evidence: Optional[str] = None


def classify_occupation(
    title: str,
    source_category: Optional[str] = None,
    department: Optional[str] = None,
    tags: Iterable[str] = (),
) -> OccupationResult:
    """Classify a job into the versioned occupation taxonomy deterministically."""
    title_l = title.lower()
    cat_dept_l = " ".join(part for part in (source_category, department) if part).lower()
    tags_list = [t.strip() for t in tags if t and t.strip()]
    tags_l = " ".join(tags_list).lower()

    matched_category = "uncategorized"
    matched_family: Optional[str] = None
    matched_evidence: Optional[str] = None

    # Precedence: title first, then category/department, then tags
    for corpus in (title_l, cat_dept_l, tags_l):
        if not corpus:
            continue
        for category, family, compiled in _COMPILED_CATEGORY_RULES:
            m = compiled.search(corpus)
            if m:
                matched_category = category
                matched_family = family
                matched_evidence = m.group(0)
                break
        if matched_category != "uncategorized":
            break

    specializations: List[str] = []
    seen = set()
    for candidate in list(tags_list) + ([source_category] if source_category else []):
        if not candidate:
            continue
        cleaned = candidate.strip()
        key = cleaned.lower()
        if cleaned and key not in seen and len(cleaned) <= 48:
            seen.add(key)
            specializations.append(cleaned)

    return OccupationResult(
        occupation_category=matched_category,
        role_family=matched_family,
        specialization_tags=specializations[:12],
        is_tech_role=matched_category in TECH_CATEGORIES,
        taxonomy_version=TAXONOMY_VERSION,
        evidence=matched_evidence,
    )


def extract_skills(text: str, existing_tags: Iterable[str] = ()) -> List[str]:
    """Deterministically extract recognizable skills/tools from text and source tags."""
    lowered = text.lower()
    found: List[str] = []
    seen = set()

    for tag in existing_tags:
        cleaned = tag.strip()
        if cleaned and cleaned.lower() not in seen and len(cleaned) <= 40:
            seen.add(cleaned.lower())
            found.append(cleaned)

    for m in _COMMON_SKILLS_RE.finditer(lowered):
        skill = m.group(1)
        if skill not in seen:
            seen.add(skill)
            found.append(skill)
            if len(found) >= 20:
                break

    return found[:20]
