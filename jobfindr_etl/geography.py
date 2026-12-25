"""Deterministic global geography, Nigeria/Africa/EMEA scope, and visa/sponsorship rules.

Locked product rules enforced here:
- Global retention: never drop US, North America, EMEA, Africa, or unknown jobs.
- Distinct scope labels: `africa` and `emea` are separate region tags, never synonyms.
- Conservative visa/work-authorisation screening:
  * Explicit work-authorization requirement with explicit NO sponsorship -> screen out
    at read time for candidates lacking that authorization.
  * Explicit employer-sponsored visa/relocation (`sponsorship_available is True`) ->
    keep visible when not explicitly excluded and preserve sponsorship signal.
  * Bare domestic relocation (`relocation_supported=True` without `sponsorship_available=True`)
    NEVER bypasses country restrictions.
  * Never infer a visa requirement from country name alone.
- Missing/unparseable location stays in the global corpus (`location_status=unknown`)
  and is excluded from the Nigeria read view (`nigeria_applicable=False`).
"""

from __future__ import annotations

import re
from typing import Dict, List, Optional, Set, Tuple

from .schemas import NormalizedJobRecord, GeographyFacts, LocationStatus, WorkMode

_COUNTRY_ALIAS_PATTERNS: Dict[str, Tuple[str, ...]] = {
    "NG": (r"\bnigeria\b", r"\blagos\b", r"\babuja\b", r"\bport harcourt\b"),
    "KE": (r"\bkenya\b", r"\bnairobi\b"),
    "ZA": (r"\bsouth africa\b", r"\bcape town\b", r"\bjohannesburg\b"),
    "GH": (r"\bghana\b", r"\baccra\b"),
    "EG": (r"\begypt\b", r"\bcairo\b"),
    "RW": (r"\brwanda\b", r"\bkigali\b"),
    "US": (
        r"\bunited states\b",
        r"\bu\.s\.a\.?\b",
        r"\bu\.s\.?\b",
        r"\busa\b",
        r"\bus only\b",
        r"\bremote\s*[-–—,/(\[]\s*us\b",
        r"\b(?:canada|uk|eu)\s*[/+&]\s*us\b",
        r"\bus\s*[/+&]\s*(?:canada|uk|eu)\b",
        r"\bremote\s+in\s+the\s+us\b",
        r"\bcalifornia\b",
        r"\b(?:san francisco|new york|austin|seattle|boston|chicago|los angeles|san diego|san jose|palo alto|mountain view)\b",
        # Explicitly exclude ambiguous ISO-2 codes (CA=Canada, CO=Colombia, DE=Germany) from bare comma state matching
        r",\s*ca\s*(?:,?\s*(?:us|usa|united states)|\b\d{5})\b",
        r",\s*(?:ny|tx|wa|ma|il|ga|fl|va|nc|nj|az|ut|pa|oh|mi|mn|tn|md)\b(?!.*canada)",
    ),
    "CA": (
        r"\bcanada\b",
        r"\btoronto\b",
        r"\bvancouver\b",
        r"\bmontreal\b",
        r"\bontario\b",
        r"\bottawa\b",
        r"\bcalgary\b",
        r"\bquebec\b",
        r"\bwaterloo\b",
    ),
    "GB": (
        r"\bunited kingdom\b",
        r"\bu\.k\.?\b",
        r"\buk only\b",
        r"\blondon(?!,\s*(?:on|ontario))\b",
        r"\bremote\s*[-–—,/(\[]\s*uk\b",
    ),
    "DE": (r"\bgermany\b", r"\bberlin\b", r"\bmunich\b"),
    "FR": (r"\bfrance\b", r"\bparis\b"),
    "NL": (r"\bnetherlands\b", r"\bamsterdam\b"),
    "IE": (r"\bireland\b", r"\bdublin\b"),
    "ES": (r"\bspain\b", r"\bmadrid\b", r"\bbarcelona\b"),
    "PT": (r"\bportugal\b", r"\blisbon\b"),
    "PL": (r"\bpoland\b", r"\bwarsaw\b"),
    "SE": (r"\bsweden\b", r"\bstockholm\b"),
    "CH": (r"\bswitzerland\b", r"\bzurich\b"),
    "AE": (r"\bunited arab emirates\b", r"\buae\b", r"\bdubai\b"),
    "IN": (r"\bindia\b", r"\bbengaluru\b", r"\bbangalore\b"),
    "AU": (r"\baustralia\b", r"\bsydney\b", r"\bmelbourne\b"),
    "BR": (r"\bbrazil\b", r"\bsao paulo\b"),
    "MX": (r"\bmexico\b", r"\bmexico city\b"),
    "SG": (r"\bsingapore\b",),
}

# Distinct region tags — NEVER collapse `africa` and `emea` into the same token.
# Exclude "south africa" and "central africa" so a single-country South Africa listing
# NEVER leaks into pan-African / Nigeria applicability!
REGION_ALIASES: Dict[str, Tuple[str, ...]] = {
    "africa": (
        r"(?<!south[\s-])(?<!central[\s-])\bafrica\b",
        r"\bsub-saharan africa\b",
        r"\bwest africa\b",
    ),
    "emea": (r"\bemea\b", r"\beurope,?\s*middle east,?\s*(?:and|&)\s*africa\b"),
    "europe": (r"\beurope\b", r"\beu only\b", r"\beuropean union\b", r"\bremote\s*[-–—,/(\[]\s*eu\b"),
    "north_america": (r"\bnorth america\b", r"\bus\s*(?:&|and|/|\+)\s*canada\b", r"\bcanada\s*(?:&|and|/|\+)\s*us\b"),
    "latam": (r"\blatam\b", r"\blatin america\b"),
    "apac": (r"\bapac\b", r"\basia[\s-]pacific\b"),
}

AFRICA_COUNTRIES = frozenset({"NG", "KE", "ZA", "GH", "EG", "RW"})
EMEA_COUNTRIES = AFRICA_COUNTRIES | frozenset({"GB", "DE", "FR", "NL", "IE", "ES", "PT", "PL", "SE", "CH", "AE"})

COUNTRY_TO_APPLICABLE_REGIONS: Dict[str, Set[str]] = {
    "NG": {"africa", "emea"},
    "KE": {"africa", "emea"},
    "ZA": {"africa", "emea"},
    "GH": {"africa", "emea"},
    "EG": {"africa", "emea"},
    "RW": {"africa", "emea"},
    "GB": {"emea", "europe"},
    "DE": {"emea", "europe"},
    "FR": {"emea", "europe"},
    "NL": {"emea", "europe"},
    "IE": {"emea", "europe"},
    "ES": {"emea", "europe"},
    "PT": {"emea", "europe"},
    "PL": {"emea", "europe"},
    "SE": {"emea", "europe"},
    "CH": {"emea", "europe"},
    "AE": {"emea"},
    "US": {"north_america"},
    "CA": {"north_america"},
    "BR": {"latam"},
    "MX": {"latam"},
    "IN": {"apac"},
    "AU": {"apac"},
    "SG": {"apac"},
}

def _compile_seq(patterns: Tuple[str, ...]) -> Tuple[re.Pattern[str], ...]:
    return tuple(re.compile(p) for p in patterns)


def _compile_map(mapping: Dict[str, Tuple[str, ...]]) -> Dict[str, Tuple[re.Pattern[str], ...]]:
    return {k: _compile_seq(v) for k, v in mapping.items()}


_COMPILED_COUNTRY_ALIASES = _compile_map(_COUNTRY_ALIAS_PATTERNS)
_COMPILED_REGION_ALIASES = _compile_map(REGION_ALIASES)

# Location-header-safe global patterns (rejects "Global Headquarters", "Global HQ", "Global Office")
_GLOBAL_HEADER_PATTERNS = _compile_seq((
    r"\bworldwide\b",
    r"\bglobal\b(?!\s*(?:hq|headquarters|office|offices|campus|hub))",
    r"\banywhere\b",
))

# Full-text global patterns: strictly anchored to work/hiring eligibility
# (prevents "Our platform serves customers worldwide" from marking an onsite/EU job global!)
_GLOBAL_CONTEXT_PATTERNS = _compile_seq((
    r"\bwork from anywhere\b",
    r"\bremote\s*[-–—,/|(\[]?\s*(?:anywhere|worldwide|global)\b",
    r"\b(?:worldwide|global)\s*[-–—,/|(\[]?\s*remote\b",
    r"\banywhere in the world\b",
    r"\b100%\s*remote\s*\(?\s*(?:global|worldwide)\b",
    r"\b(?:hiring|open|distributed)\s+(?:globally|worldwide)\b",
))

_EXCLUSION_PATTERNS = _compile_map({
    "NG": (
        r"\bexcept(?:\s+for)?\s+(?:candidates|applicants|people)\s+(?:based\s+)?in\s+nigeria\b",
        r"\bnigeria\s+(?:(?:are|is)\s+)?(?:not eligible|ineligible|excluded)\b",
        r"\b(?:candidates?|applicants?|reside|live|based|located)\s+outside\s+nigeria\b",
        r"\b(?:except(?:\s+for)?(?:\s+residents\s+of)?|(?:do\s+not|don't|cannot)\s+hire\s+in)\s+nigeria\b",
        r"\bexclud(?:ing|es)\s+[^.\n]{0,80}\b(?:nigeria|(?<!south[\s-])(?<!central[\s-])africa|west africa)\b",
        r"\bnot\s+(?:available|open|hiring)\s+in\s+[^.\n]{0,60}\b(?:nigeria|(?<!south[\s-])(?<!central[\s-])africa|west africa)\b",
        r"\bcannot\s+hire\s+in\s+[^.\n]{0,60}\b(?:nigeria|(?<!south[\s-])(?<!central[\s-])africa)\b",
    ),
    "US": (
        r"\bexclud(?:ing|es)\s+[^.\n]{0,60}\b(?:us|united states)\b",
        r"\boutside\s+(?:the\s+)?(?:us|united states)\b",
    ),
})

_COUNTRY_ONLY_RESTRICTION_PATTERNS = _compile_map({
    "US": (
        r"\bus\s+only\b",
        r"\bu\.s\.?\s+only\b",
        r"\bunited states\s+only\b",
        r"\bmust\s+(?:be\s+)?(?:located|reside|based)\s+in\s+(?:the\s+)?(?:us|u\.s\.|united states)\b",
        r"\bus\s+citizens?\s+only\b",
        r"\bauthorized to work in the (?:us|u\.s\.|united states)\b",
    ),
    "GB": (
        r"\buk\s+only\b",
        r"\bunited kingdom\s+only\b",
        r"\bmust\s+(?:be\s+)?(?:located|reside|based)\s+in\s+(?:the\s+)?(?:uk|united kingdom)\b",
        r"\bright to work in the uk\b",
    ),
    "CA": (
        r"\bcanada\s+only\b",
        r"\bmust\s+(?:be\s+)?(?:located|reside|based)\s+in\s+canada\b",
    ),
    "DE": (
        r"\bgermany\s+only\b",
        r"\bmust\s+(?:be\s+)?(?:located|reside|based)\s+in\s+germany\b",
    ),
    "NG": (
        r"\bnigeria\s+only\b",
        r"\bmust\s+(?:be\s+)?(?:located|reside|based)\s+in\s+nigeria\b",
    ),
})

_REGION_ONLY_PATTERNS = _compile_map({
    "europe": (r"\beu\s+only\b", r"\beurope\s+only\b", r"\bmust\s+(?:be\s+)?(?:located|reside|based)\s+in\s+(?:the\s+)?(?:eu|europe)\b"),
    "north_america": (r"\bnorth america\s+only\b", r"\bus\s*(?:&|and|/|\+)\s*canada\s+only\b"),
    "latam": (r"\blatam\s+only\b", r"\blatin america\s+only\b"),
    "apac": (r"\bapac\s+only\b",),
})

# Conditional prefix check so "If based in the US, must be authorized to work in the US"
# inside a Worldwide job does NOT wipe out global_remote or hide the job from Nigeria.
_CONDITIONAL_RESTRICTION_RE = re.compile(
    r"(?:\bif\s+(?:you\s+are\s+)?(?:based|located|residing|living|working|applying|in)\b"
    r"|\bfor\s+(?:us|u\.s\.|united states|uk|canadian|canada|eu)[- ]?(?:based\s+)?(?:candidates|applicants|employees|hires|roles)\b"
    r"|\bwhen\s+working\s+in\b"
    r"|\bwhere\s+applicable\b)"
)

# Tightly bound negation patterns (prevents false positive on "no rigid hours; we offer visa sponsorship")
_NO_SPONSORSHIP_PATTERNS = _compile_seq((
    r"\b(?:no|without)\s+(?:visa|h-?1b|work)\s+sponsorship\b",
    r"\b(?:not\s+offering|cannot|can't|unable\s+to|do\s+not|does\s+not|will\s+not|won't)\s+(?:provide\s+|offer\s+)?(?:visa\s+|h-?1b\s+)?sponsor(?:ship|ing)?\b",
    r"\b(?:visa|h-?1b)?\s*sponsorship\s+(?:is\s+)?not\s+(?:available|offered|provided)\b",
))

_SPONSORSHIP_OFFERED_PATTERNS = _compile_seq((
    r"\b(?:visa|h-?1b)\s+sponsorship\s+(?:is\s+)?(?:available|provided|offered|included|supported)\b",
    r"\b(?:we\s+)?(?:offer|provide|support)\s+(?:full\s+)?(?:visa|h-?1b|work\s+visa)\s+sponsorship\b",
    r"\b(?:we|employer)\s+(?:will\s+)?sponsor\s+(?:a\s+)?(?:work\s+|h-?1b\s+)?visas?\b",
    r"\bemployer[- ]sponsored\s+(?:visa|relocation)\b",
    r"\bsponsored\s+relocation\b",
))

_VISA_REQUIRED_PATTERNS = _compile_seq((
    r"\b(?:must\s+be\s+)?(?:legally\s+)?authorized\s+to\s+work\s+in\b",
    r"\bvalid\s+work\s+(?:permit|authorization|visa)\s+(?:in|for)\b",
    r"\bright\s+to\s+work\s+in\b",
    r"\bsecurity\s+clearance\b",
    r"\bus\s+citizens?\s+or\s+green\s+card\b",
))

_RELOCATION_PATTERNS = _compile_seq((
    r"\brelocation\s+(?:assistance|package|support|provided|offered|sponsored|available)\b",
    r"\bopen\s+to\s+relocation\b",
    r"\bsponsored\s+relocation\b",
    r"\bhelp\s+you\s+relocate\b",
))

_WM_NOT_REMOTE_RE = re.compile(r"\b(not\s+remote|no\s+remote|non[\s_-]?remote|on[\s_-]?site\s+only|in[\s_-]?office\s+only)\b")
_WM_HYBRID_RE = re.compile(r"\bhybrid\b")
_WM_REMOTE_LOC_RE = re.compile(r"\b(remote|work from anywhere|worldwide|wfh)\b")
_WM_REMOTE_TITLE_RE = re.compile(r"\b(remote|work from anywhere|wfh)\b")
_WM_ONSITE_RE = re.compile(r"\b(on[\s_-]?site|in[\s_-]?office|in[\s_-]?person)\b")
_WM_DESC_ONSITE_RE = re.compile(r"\b(not\s+remote|on[\s_-]?site\s+only|in[\s_-]?office\s+(?:5|five)\s+days)\b")
_WM_DESC_HYBRID_RE = re.compile(r"\bhybrid\s+(?:work|role|schedule|model)\b")
_WM_DESC_REMOTE_RE = re.compile(r"\b(fully\s+remote|100%\s+remote|remote[- ]first|work\s+remotely|globally\s+distributed\s+team)\b")
_LOC_SPLIT_RE = re.compile(r"[;|]")
_ISO2_CODE_RE = re.compile(r"^[A-Z]{2}$")


def _is_conditional_clause(text: str, match_start: int) -> bool:
    """Return True if the match sits inside a conditional clause like 'If based in the US, ...'."""
    window_start = max(0, match_start - 90)
    prefix = text[window_start:match_start]
    # Limit to current sentence/line so earlier sentences don't mask this one
    for sep in ("\n", ".", ";"):
        pos = prefix.rfind(sep)
        if pos != -1:
            prefix = prefix[pos + 1 :]
    return bool(_CONDITIONAL_RESTRICTION_RE.search(prefix))


def detect_work_mode(
    location_raw: Optional[str],
    title: str,
    description_text: str,
    hint: Optional[str] = None,
) -> WorkMode:
    """Deterministically detect remote / hybrid / onsite / unknown work mode."""
    # Some ATS remote flags also cover hybrid roles requiring office attendance.
    if hint and hint.lower() == "remote" and re.search(
        r"\b(?:we follow|we use|we have) a hybrid work model\b.{0,80}\bfor this role\b", description_text, re.I
    ):
        return WorkMode.HYBRID
    # 1. Structured ATS hint takes precedence (handles Workable/Lever/Ashby `on_site`, `hybrid`, `remote`)
    if hint and hint.strip():
        h = hint.strip().lower()
        if _WM_NOT_REMOTE_RE.search(h) or _WM_ONSITE_RE.search(h):
            return WorkMode.ONSITE
        if _WM_HYBRID_RE.search(h):
            return WorkMode.HYBRID
        if _WM_REMOTE_LOC_RE.search(h):
            return WorkMode.REMOTE

    # 2. Location field before title (so "Director of Worldwide Sales" in "New York, NY (On-site)" stays ONSITE!)
    loc_l = (location_raw or "").lower()
    title_l = title.lower()
    primary = f"{loc_l} {title_l}"
    if _WM_NOT_REMOTE_RE.search(primary):
        return WorkMode.ONSITE
    if _WM_HYBRID_RE.search(primary):
        return WorkMode.HYBRID
    if _WM_ONSITE_RE.search(loc_l):
        return WorkMode.ONSITE
    if _WM_REMOTE_LOC_RE.search(loc_l):
        return WorkMode.REMOTE
    if _WM_ONSITE_RE.search(title_l):
        return WorkMode.ONSITE
    if _WM_REMOTE_TITLE_RE.search(title_l):
        return WorkMode.REMOTE

    sample = description_text[:2000].lower()
    if _WM_DESC_ONSITE_RE.search(sample):
        return WorkMode.ONSITE
    if _WM_DESC_HYBRID_RE.search(sample) or "#li-hybrid" in description_text[-2000:].lower():
        return WorkMode.HYBRID
    if _WM_DESC_REMOTE_RE.search(sample):
        return WorkMode.REMOTE
    return WorkMode.UNKNOWN


def recompute_regional_applicability(facts: GeographyFacts) -> GeographyFacts:
    """Single DRY source of truth deriving Nigeria/Africa/EMEA flags from normalized geography."""
    facts.africa_applicable = (
        "africa" in facts.allowed_work_regions
        or facts.global_remote
        or any(c in AFRICA_COUNTRIES for c in facts.allowed_work_countries)
    )
    facts.emea_applicable = (
        "emea" in facts.allowed_work_regions
        or "africa" in facts.allowed_work_regions
        or "europe" in facts.allowed_work_regions
        or facts.global_remote
        or any(c in EMEA_COUNTRIES for c in facts.allowed_work_countries)
    )
    facts.nigeria_applicable = is_job_visible_for_country(facts, "NG")
    return facts


_HIRING_CUE = re.compile(
    r"\b(?:remote(?:ly)?|location|based|reside|live in|located|hiring|we hire|candidates?|"
    r"applicants?|open to|open across|restricted to|eligible to work|work from|work in)\b"
)
_NON_HIRING_CUE = re.compile(
    r"\b(?:customers?|clients?|sales (?:teams?|territor(?:y|ies))|markets?|headquarters|offices?|"
    r"our (?:team|staff)|equal opportunity|african american|protected veteran|sexual orientation)\b"
)


def hiring_clauses(description: str) -> list[str]:
    """Separate location requirements from nearby customer and company geography."""
    return [
        clause for clause in re.split(r"[\n;!?]|(?<=\.)\s+", description.lower())
        if _HIRING_CUE.search(clause) and not _NON_HIRING_CUE.search(clause)
    ]


def supports_global_hiring(quote: str, description: str) -> bool:
    """Do not promote a time zone or a worldwide customer base to global hiring."""
    text = " ".join(quote.lower().split())
    return any(
        text in " ".join(clause.split()) and any(p.search(clause) for p in _GLOBAL_CONTEXT_PATTERNS)
        for clause in hiring_clauses(description)
    )


def extract_geography_facts(
    location_raw: Optional[str],
    title: str,
    description_text: str,
    *,
    country_code_hint: Optional[str] = None,
) -> GeographyFacts:
    """Extract global allowed-work countries/regions/global scope and visa/sponsorship facts."""
    evidence: List[str] = []
    work_locations: List[str] = []
    if location_raw and location_raw.strip():
        work_locations = [part.strip() for part in _LOC_SPLIT_RE.split(location_raw) if part.strip()]

    loc_field_lower = (location_raw or "").lower()
    title_lower = title.lower()
    full_text = "\n".join(part for part in (location_raw, title, description_text) if part)
    full_lower = full_text.lower()

    allowed_countries: List[str] = []
    allowed_regions: List[str] = []
    excluded_countries: List[str] = []
    global_remote = False

    # "Applicants outside Nigeria are not eligible" restricts the role to Nigeria.
    exclusion_text = re.sub(
        r"\boutside\s+nigeria\s+(?:(?:are|is)\s+)?(?:not eligible|ineligible|excluded)\b",
        "", full_lower,
    )
    # 1. Explicit country/region exclusions
    for code, patterns in _EXCLUSION_PATTERNS.items():
        for pattern in patterns:
            m = pattern.search(exclusion_text)
            if m:
                if code not in excluded_countries:
                    excluded_countries.append(code)
                evidence.append(f"excluded:{code}:{m.group(0).strip()}")
                break

    # 2. Scan `location_raw` for explicit regions and countries FIRST (never cross-join with title!)
    for region, patterns in _COMPILED_REGION_ALIASES.items():
        for pattern in patterns:
            m = pattern.search(loc_field_lower)
            if m:
                if region not in allowed_regions:
                    allowed_regions.append(region)
                evidence.append(f"region:{region}:{m.group(0).strip()}")
                break

    for code, patterns in _COMPILED_COUNTRY_ALIASES.items():
        if code in excluded_countries:
            continue
        for pattern in patterns:
            m = pattern.search(loc_field_lower)
            if m:
                if code not in allowed_countries:
                    allowed_countries.append(code)
                evidence.append(f"country:{code}:{m.group(0).strip()}")
                break

    loc_field_has_specific_geo = bool(allowed_countries or allowed_regions)

    # 2b. Only fall back to `title` for countries/regions when `location_raw` had no concrete geography
    if not loc_field_has_specific_geo:
        for region, patterns in _COMPILED_REGION_ALIASES.items():
            for pattern in patterns:
                m = pattern.search(title_lower)
                if m:
                    if region not in allowed_regions:
                        allowed_regions.append(region)
                    evidence.append(f"title_region:{region}:{m.group(0).strip()}")
                    break

        for code, patterns in _COMPILED_COUNTRY_ALIASES.items():
            if code in excluded_countries:
                continue
            for pattern in patterns:
                m = pattern.search(title_lower)
                if m:
                    if code not in allowed_countries:
                        allowed_countries.append(code)
                    evidence.append(f"title_country:{code}:{m.group(0).strip()}")
                    break

    # 3. Global remote signals in header (evaluated per-field before country_code_hint!)
    for pattern in _GLOBAL_HEADER_PATTERNS:
        m = pattern.search(loc_field_lower)
        if m:
            global_remote = True
            evidence.append(f"global_header:{m.group(0).strip()}")
            break
    if not global_remote:
        for pattern in _GLOBAL_CONTEXT_PATTERNS:
            m = pattern.search(loc_field_lower)
            if m:
                global_remote = True
                evidence.append(f"global_loc_context:{m.group(0).strip()}")
                break
    if not global_remote and not loc_field_has_specific_geo:
        for pattern in _GLOBAL_CONTEXT_PATTERNS:
            m = pattern.search(title_lower)
            if m:
                global_remote = True
                evidence.append(f"global_title_context:{m.group(0).strip()}")
                break

    # 3b. Structured ISO-2 country code hint (e.g. SmartRecruiters location.country="ng") applies ONLY
    #     when header did not already establish a global or regional scope!
    if country_code_hint and not global_remote and not allowed_regions:
        cc = country_code_hint.strip().upper()
        if cc == "UK":
            cc = "GB"
        if _ISO2_CODE_RE.match(cc) and cc not in excluded_countries and cc not in allowed_countries:
            allowed_countries.append(cc)
            evidence.append(f"source_country_code:{cc}")

    header_has_specific_geo = bool(allowed_countries or allowed_regions)

    if not global_remote and not header_has_specific_geo:
        scope_text = "\n".join(
            clause for clause in re.split(r"[\n;!?]|(?<=\.)\s+", description_text.lower())
            if not _NON_HIRING_CUE.search(clause)
        )
        for pattern in _GLOBAL_CONTEXT_PATTERNS:
            m = pattern.search(scope_text)
            if m:
                global_remote = True
                evidence.append(f"global_remote:{m.group(0).strip()}")
                break

    # 4. Explicit country-only & region-only restrictions (override vague global claims unless conditional)
    restricted_to_countries: List[str] = []
    for code, patterns in _COUNTRY_ONLY_RESTRICTION_PATTERNS.items():
        if code in excluded_countries:
            continue
        for pattern in patterns:
            m = pattern.search(full_lower)
            if m and not (global_remote and _is_conditional_clause(full_lower, m.start())):
                if code not in restricted_to_countries:
                    restricted_to_countries.append(code)
                evidence.append(f"restricted_country:{code}:{m.group(0).strip()}")
                break

    restricted_to_regions: List[str] = []
    for region, patterns in _REGION_ONLY_PATTERNS.items():
        for pattern in patterns:
            m = pattern.search(full_lower)
            if m and not (global_remote and _is_conditional_clause(full_lower, m.start())):
                if region not in restricted_to_regions:
                    restricted_to_regions.append(region)
                evidence.append(f"restricted_region:{region}:{m.group(0).strip()}")
                break

    # 5. If header had no geography, scan explicit location/eligibility lines in description
    #    (skipping EEO/diversity lines to avoid "African American" false matches)
    if not allowed_countries and not allowed_regions and not global_remote:
        eligibility_lines = hiring_clauses(description_text)
        eligibility_context = "\n".join(eligibility_lines)
        for region, patterns in _COMPILED_REGION_ALIASES.items():
            for pattern in patterns:
                m = pattern.search(eligibility_context)
                if m:
                    if region not in allowed_regions:
                        allowed_regions.append(region)
                    evidence.append(f"desc_region:{region}:{m.group(0).strip()}")
                    break
        for code, patterns in _COMPILED_COUNTRY_ALIASES.items():
            if code in excluded_countries:
                continue
            for pattern in patterns:
                m = pattern.search(eligibility_context)
                if m:
                    if code not in allowed_countries:
                        allowed_countries.append(code)
                    evidence.append(f"desc_country:{code}:{m.group(0).strip()}")
                    break

    # Explicit country-only or region-only restriction ALWAYS overrides global_remote
    if restricted_to_countries:
        for code in restricted_to_countries:
            if code not in allowed_countries:
                allowed_countries.append(code)
        global_remote = False
    if restricted_to_regions:
        for region in restricted_to_regions:
            if region not in allowed_regions:
                allowed_regions.append(region)
        global_remote = False

    # 6. Visa / work authorization / sponsorship / relocation (strictly explicit signals only!)
    sponsorship_available: Optional[bool] = None
    visa_required: Optional[bool] = None
    relocation_supported: Optional[bool] = None

    for pattern in _NO_SPONSORSHIP_PATTERNS:
        m = pattern.search(full_lower)
        if m:
            sponsorship_available = False
            evidence.append(f"no_sponsorship:{m.group(0).strip()}")
            break

    if sponsorship_available is None:
        for pattern in _SPONSORSHIP_OFFERED_PATTERNS:
            m = pattern.search(full_lower)
            if m:
                sponsorship_available = True
                evidence.append(f"sponsorship_offered:{m.group(0).strip()}")
                break

    for pattern in _VISA_REQUIRED_PATTERNS:
        m = pattern.search(full_lower)
        if m and not (global_remote and _is_conditional_clause(full_lower, m.start())):
            visa_required = True
            evidence.append(f"visa_required:{m.group(0).strip()}")
            break

    for pattern in _RELOCATION_PATTERNS:
        m = pattern.search(full_lower)
        if m:
            relocation_supported = True
            evidence.append(f"relocation:{m.group(0).strip()}")
            break

    if allowed_countries or allowed_regions or global_remote:
        location_status = LocationStatus.PARSED
    elif location_raw and location_raw.strip().lower() in {"remote", "remote - flexible", "flexible"}:
        location_status = LocationStatus.AMBIGUOUS
        evidence.append("ambiguous_remote_without_geography")
    else:
        location_status = LocationStatus.UNKNOWN

    facts = GeographyFacts(
        work_locations=work_locations,
        allowed_work_countries=allowed_countries,
        allowed_work_regions=allowed_regions,
        excluded_countries=excluded_countries,
        global_remote=global_remote,
        location_status=location_status,
        visa_or_authorization_required=visa_required,
        sponsorship_available=sponsorship_available,
        relocation_supported=relocation_supported,
        evidence=evidence[:15],
    )
    return recompute_regional_applicability(facts)


def is_job_visible_for_country(
    facts: GeographyFacts,
    candidate_country: str,
    candidate_authorized_countries: Optional[Set[str]] = None,
) -> bool:
    """Authoritative read-time visibility policy for a candidate's work-location country.

    Rules:
    1. Explicit country exclusion -> False.
    2. Unknown/ambiguous location -> False for country-specific view (retained globally).
    3. Explicit visa/authorization requirement WITH explicit no sponsorship -> False
       unless candidate holds authorization in one of the allowed countries.
    4. Direct country match, global remote, or applicable declared region -> True.
    5. Employer-sponsored visa/relocation (`sponsorship_available is True`) -> True when
       not explicitly excluded (bare domestic relocation without explicit visa sponsorship
       does NOT bypass location rules!).
    """
    country = candidate_country.strip().upper()
    authorized = {c.upper() for c in (candidate_authorized_countries or set())} | {country}

    if country in facts.excluded_countries:
        return False

    if facts.location_status != LocationStatus.PARSED:
        return False

    if facts.visa_or_authorization_required is True and facts.sponsorship_available is False:
        if not any(c in authorized for c in facts.allowed_work_countries):
            return False

    if country in facts.allowed_work_countries:
        return True

    if facts.global_remote:
        return True

    applicable_regions = COUNTRY_TO_APPLICABLE_REGIONS.get(country, set())
    if any(r in applicable_regions for r in facts.allowed_work_regions):
        return True

    # Out-of-region role is visible ONLY when employer explicitly offers visa sponsorship
    # (never on bare domestic relocation_supported alone!)
    if facts.sponsorship_available is True:
        return True

    return False


def eligible_for_v0(record: NormalizedJobRecord) -> bool:
    """Apply read-time country, remote work-mode, and visa visibility policy for the V0 Nigeria site."""
    if record.source_status == "closed":
        return False
    # Physical onsite/hybrid roles outside Nigeria are retained canonically, and only visible in V0
    # when located in Nigeria or explicitly offering employer visa sponsorship.
    if record.work_mode in {WorkMode.ONSITE, WorkMode.HYBRID}:
        if (
            "NG" not in record.geography.allowed_work_countries
            and record.geography.sponsorship_available is not True
        ):
            return False
    return is_job_visible_for_country(record.geography, "NG")
