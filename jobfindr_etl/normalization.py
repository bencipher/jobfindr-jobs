"""Deterministic HTML/JSON-LD/section parsing, normalization, and fingerprinting."""

from __future__ import annotations

import hashlib
import html
from html.parser import HTMLParser
import json
import re
from typing import Dict, List, Optional, Tuple

from .geography import detect_work_mode, extract_geography_facts
from .schemas import FieldProvenance, NormalizedJobRecord, RawJobEnvelope, V0ExperienceLevel
from .taxonomy import classify_occupation, extract_skills
from .url_utils import (
    canonicalize_url,
    extract_registrable_domain_label,
    normalize_company_domain,
    normalize_company_name,
    registrable_domain,
)

EXTRACTOR_VERSION = "deterministic.2026.12.v2"

_SECTION_HEADINGS = {
    "responsibilities": (
        "responsibilities",
        "what you'll do",
        "what you will do",
        "your role",
        "the role",
        "key responsibilities",
        "day to day",
    ),
    "requirements": (
        "requirements",
        "qualifications",
        "what you bring",
        "what we're looking for",
        "who you are",
        "must have",
        "minimum qualifications",
        "skills & experience",
    ),
    "preferred": (
        "nice to have",
        "preferred qualifications",
        "bonus points",
        "preferred",
    ),
    "benefits": (
        "benefits",
        "perks",
        "what we offer",
        "why join us",
        "compensation & benefits",
    ),
}

_STOP_HEADINGS = (
    "about us",
    "about the company",
    "equal opportunity",
    "equal employment",
    "diversity",
    "how to apply",
    "interview process",
    "privacy notice",
)

_CURRENCY_SYMBOLS = {"$": "USD", "€": "EUR", "£": "GBP", "₦": "NGN"}

_LANGUAGE_PATTERNS: Tuple[Tuple[str, re.Pattern[str]], ...] = (
    ("English", re.compile(r"\benglish\b")),
    ("French", re.compile(r"\bfrench\b")),
    ("Spanish", re.compile(r"\bspanish\b")),
    ("German", re.compile(r"\bgerman\b")),
    ("Portuguese", re.compile(r"\bportuguese\b")),
    ("Arabic", re.compile(r"\barabic\b")),
)

_WS_RE = re.compile(r"\s+")
_YEARS_EXP_RE = re.compile(
    r"\b(\d{1,2})\s*(?:\+|to|-|–)?\s*(\d{1,2})?\s*\+?\s*years?(?:'|\s+of)?\s+"
    r"(?:professional\s+|relevant\s+|hands-on\s+|commercial\s+|proven\s+)?"
    r"(?:experience|building|working|developing|leading|managing)\b"
)
_EXP_INTERN_RE = re.compile(r"\b(intern|internship|co-op)\b")
_EXP_EXEC_RE = re.compile(r"\b(vp|vice president|chief\s+\w+\s+officer|cto|cfo|ceo|cpo|director|head of|executive)\b")
_EXP_MID_SENIOR_RE = re.compile(r"\b(mid[\s/-]+to[\s/-]+senior|mid/senior|mid-senior)\b")
_EXP_SENIOR_RE = re.compile(
    r"\b(?:senior|sr\.?|staff|principal|architect"
    r"|(?:tech|team|engineering|design|product|data|qa|devops|cloud|security|frontend|backend|fullstack|mobile|analytics|marketing|growth|operations|support|project|program)\s+lead"
    r"|lead\s+(?:engineer|developer|designer|architect|manager|scientist|analyst|researcher|consultant|director|product))\b"
)
_EXP_ENTRY_RE = re.compile(r"\b(junior|jr\.?|entry[\s-]?level|graduate|associate|new grad)\b")
_EXP_MIDDLE_RE = re.compile(r"\b(mid[\s-]?level|intermediate|middle)\b")

_COMMIT_FULL_RE = re.compile(r"\b(full[\s-]?time|permanent|regular)\b")
_COMMIT_PART_RE = re.compile(r"\bpart[\s-]?time\b")
_COMMIT_CONTRACT_RE = re.compile(r"\b(contract|contractor|freelance|consulting)\b")
_COMMIT_INTERN_RE = re.compile(r"\b(intern|internship)\b")

_SALARY_DESC_RE = re.compile(
    r"([$€£₦]|USD|EUR|GBP|NGN)\s*([\d,]+(?:\.\d+)?[kK]?)\s*(?:-|–|to)\s*"
    r"(?:[$€£₦]|USD|EUR|GBP|NGN)?\s*([\d,]+(?:\.\d+)?[kK]?)"
    r"(?:\s*/?\s*(year|yr|annum|month|mo|hour|hr))?",
    re.IGNORECASE,
)
_SALARY_PARSE_RE = re.compile(
    r"([$€£₦]|USD|EUR|GBP|NGN)\s*([\d,]+(?:\.\d+)?[kK]?)\s*"
    r"(?:(?:-|–|to)\s*(?:[$€£₦]|USD|EUR|GBP|NGN)?\s*([\d,]+(?:\.\d+)?[kK]?))?"
    r"(?:\s*/?\s*(year|yr|annum|month|mo|hour|hr))?",
    re.IGNORECASE,
)
# Reject corporate valuation / funding figures like "$1 - $5 billion valuation" or "$2M - $5M ARR"
_NON_SALARY_SUFFIX_RE = re.compile(
    r"^\s*(?:[mMbB]\b|mm\b|bn\b|million\b|billion\b|trillion\b|arr\b|valuation\b|funding\b|raised\b|revenue\b|series\b)",
    re.IGNORECASE,
)
_NON_SALARY_INLINE_RE = re.compile(
    r"\d\s*(?:[mMbB]\b|mm\b|bn\b|million\b|billion\b|trillion\b)",
    re.IGNORECASE,
)
_TIMEZONE_RE = re.compile(
    r"\b((?:UTC|GMT)\s*[+-]\d{1,2}(?:\s*(?:to|-|–)\s*(?:UTC|GMT)?\s*[+-]\d{1,2})?|WAT|CET|EST|PST|EMEA\s+time\s*zones?)\b",
    re.IGNORECASE,
)
_URL_CANDIDATE_RE = re.compile(r"https?://[a-zA-Z0-9.-]+\.[a-zA-Z]{2,}(?:/[^\s\"'<>)\]]*)?", re.IGNORECASE)
_EMAIL_DOMAIN_RE = re.compile(
    r"\b(?:careers?|jobs?|recruiting|talent|hr|hiring|hello|info|contact|people|apply)@([a-zA-Z0-9.-]+\.[a-zA-Z]{2,})\b",
    re.IGNORECASE,
)
_EXPLICIT_COMPANY_HEADING_RE = re.compile(
    r"^(?:about\s+(?:us|the\s+company|our\s+company)|who\s+we\s+are|company\s+overview|our\s+company|get\s+to\s+know\s+us)[:\s]*$",
    re.IGNORECASE,
)
_ABOUT_NAMED_HEADING_RE = re.compile(r"^about\s+([a-zA-Z0-9 .,&'_-]{2,45})[:\s]*$", re.IGNORECASE)
_NON_COMPANY_ABOUT_TARGET_RE = re.compile(
    r"^(?:you|your\b|this\b|the\s+(?:role|job|position|opportunity|team|department|org|organization|process|interview|benefits|compensation)|our\s+(?:team|role|stack|benefits|culture|process))\b",
    re.IGNORECASE,
)
_ROLE_HEADING_RE = re.compile(
    r"^(?:the\s+role|about\s+(?:you|the\s+role|this\s+role|the\s+team|the\s+job|the\s+position)|your\s+role|what\s+you(?:'ll|\s+will)\s+do|responsibilities|requirements|qualifications)[!?:\s]*$",
    re.IGNORECASE,
)
_GENERIC_COMPANY_WORDS = frozenset(
    {
        "labs",
        "lab",
        "tech",
        "technologies",
        "technology",
        "software",
        "systems",
        "solutions",
        "security",
        "cloud",
        "data",
        "global",
        "group",
        "media",
        "digital",
        "network",
        "networks",
        "ventures",
        "capital",
        "partners",
        "health",
        "care",
        "careers",
        "career",
        "jobs",
        "job",
        "hiring",
        "team",
        "work",
        "studio",
        "studios",
        "agency",
        "consulting",
        "services",
        "platform",
        "engineering",
        "robotics",
        "analytics",
        "finance",
    }
)


def _decode_escaped_html(raw_html: str) -> str:
    """Unescape once ONLY when ATS APIs return double-encoded HTML like `&lt;p&gt;`."""
    if "&lt;" in raw_html and "<" not in raw_html[:500]:
        return html.unescape(raw_html)
    return raw_html


class _TextExtractor(HTMLParser):
    """Stdlib HTML-to-text extractor skipping script/style blocks."""

    def __init__(self) -> None:
        super().__init__(convert_charrefs=True)
        self._skip_depth = 0
        self._chunks: List[str] = []

    def handle_starttag(self, tag: str, attrs) -> None:
        t = tag.lower()
        if t in {"script", "style", "noscript"}:
            self._skip_depth += 1
        elif t in {"p", "br", "li", "div", "h1", "h2", "h3", "h4", "h5", "h6", "tr"}:
            self._chunks.append("\n")

    def handle_endtag(self, tag: str) -> None:
        t = tag.lower()
        if t in {"script", "style", "noscript"} and self._skip_depth > 0:
            self._skip_depth -= 1
        elif t in {"p", "li", "div", "h1", "h2", "h3", "h4", "h5", "h6", "tr"}:
            self._chunks.append("\n")

    def handle_data(self, data: str) -> None:
        if self._skip_depth == 0:
            self._chunks.append(data)

    def get_text(self) -> str:
        raw = "".join(self._chunks)
        lines = [_WS_RE.sub(" ", line).strip() for line in raw.splitlines()]
        return "\n".join(line for line in lines if line)


class _SectionAndJsonLdParser(HTMLParser):
    """Stack-based stdlib HTML parser preserving nested tags and auto-closing unclosed `<p>`."""

    _TRACKED_BLOCKS = frozenset({"h1", "h2", "h3", "h4", "p", "li", "strong", "b"})
    _P_CLOSERS = frozenset({"h1", "h2", "h3", "h4", "p", "li", "ul", "ol", "div", "section"})

    def __init__(self) -> None:
        super().__init__(convert_charrefs=True)
        self.json_ld_blocks: List[str] = []
        self.elements: List[Tuple[str, str]] = []
        self._in_json_ld = False
        self._json_buf: List[str] = []
        # Stack of (tag_name, text_chunks) so <li><strong>Python:</strong> 5+ yrs</li> stays intact!
        self._stack: List[Tuple[str, List[str]]] = []

    def _pop_at(self, idx: int) -> None:
        popped_tag, chunks = self._stack.pop(idx)
        text = _WS_RE.sub(" ", "".join(chunks)).strip()
        if self._stack:
            if text:
                self._stack[-1][1].append(f" {text} ")
        elif text:
            self.elements.append((popped_tag, text))

    def handle_starttag(self, tag: str, attrs) -> None:
        t = tag.lower()
        attr_map = {k.lower(): (v or "") for k, v in attrs}
        if t == "script" and "ld+json" in attr_map.get("type", "").lower():
            self._in_json_ld = True
            self._json_buf = []
            return
        # HTML5 implicit </p> closing: prevent an unclosed <p> from swallowing subsequent headings/bullets
        if t in self._P_CLOSERS and self._stack and self._stack[-1][0] == "p":
            self._pop_at(len(self._stack) - 1)
        if t in self._TRACKED_BLOCKS:
            self._stack.append((t, []))

    def handle_endtag(self, tag: str) -> None:
        t = tag.lower()
        if t == "script" and self._in_json_ld:
            self.json_ld_blocks.append("".join(self._json_buf))
            self._in_json_ld = False
            self._json_buf = []
            return
        if not self._stack:
            return
        for idx in range(len(self._stack) - 1, -1, -1):
            if self._stack[idx][0] == t:
                self._pop_at(idx)
                break

    def close(self) -> None:
        super().close()
        while self._stack:
            self._pop_at(len(self._stack) - 1)

    def handle_data(self, data: str) -> None:
        if self._in_json_ld:
            self._json_buf.append(data)
        elif self._stack:
            self._stack[-1][1].append(data)


def html_to_clean_text(raw_html: Optional[str]) -> str:
    """Convert raw HTML (including double-escaped ATS HTML) to clean plain text."""
    if not raw_html:
        return ""
    parser = _TextExtractor()
    parser.feed(_decode_escaped_html(raw_html))
    parser.close()
    return parser.get_text()


def extract_json_ld_job(raw_html: Optional[str]) -> Dict[str, object]:
    """Extract Schema.org JobPosting JSON-LD block if present in HTML."""
    if not raw_html or "application/ld+json" not in raw_html.lower():
        return {}
    parser = _SectionAndJsonLdParser()
    parser.feed(raw_html)
    parser.close()
    for block in parser.json_ld_blocks:
        try:
            payload = json.loads(block)
        except (ValueError, TypeError):
            continue
        candidates = payload if isinstance(payload, list) else [payload]
        for item in candidates:
            if isinstance(item, dict):
                if item.get("@type") == "JobPosting":
                    return item
                graph = item.get("@graph")
                if isinstance(graph, list):
                    for node in graph:
                        if isinstance(node, dict) and node.get("@type") == "JobPosting":
                            return node
    return {}


def _match_heading(lower_line: str) -> Optional[str]:
    for bucket, keywords in _SECTION_HEADINGS.items():
        if any(kw in lower_line for kw in keywords):
            return bucket
    return None


def _is_stop_heading(lower_line: str) -> bool:
    return any(stop in lower_line for stop in _STOP_HEADINGS)


def extract_sections(raw_html: Optional[str], plain_text: str) -> Dict[str, List[str]]:
    """Deterministically extract bulleted sections from HTML headings/lists or plain text."""
    sections: Dict[str, List[str]] = {
        "responsibilities": [],
        "requirements": [],
        "preferred": [],
        "benefits": [],
    }

    if raw_html and ("<li" in raw_html.lower() or "&lt;li" in raw_html.lower() or "<h" in raw_html.lower()):
        parser = _SectionAndJsonLdParser()
        parser.feed(_decode_escaped_html(raw_html))
        parser.close()
        current_bucket: Optional[str] = None
        for tag, text in parser.elements:
            low = text.lower().rstrip(":")
            if tag in {"h1", "h2", "h3", "h4", "strong", "b", "p"} and len(low) <= 80:
                if _is_stop_heading(low):
                    current_bucket = None
                    continue
                matched = _match_heading(low)
                if matched:
                    current_bucket = matched
                    continue
            if tag == "li" and current_bucket and len(text) >= 6:
                if text not in sections[current_bucket] and len(sections[current_bucket]) < 20:
                    sections[current_bucket].append(text)

    if not any(sections.values()) and plain_text:
        current_bucket = None
        for raw_line in plain_text.splitlines():
            line = raw_line.strip()
            if not line:
                continue
            low = line.lower().rstrip(":")
            if len(low) <= 70:
                if _is_stop_heading(low):
                    current_bucket = None
                    continue
                matched = _match_heading(low)
                if matched:
                    current_bucket = matched
                    continue
            if current_bucket and (line.startswith(("-", "*", "•", "·")) or len(line) >= 15):
                item = line.lstrip("-*•· ").strip()
                if item and item not in sections[current_bucket] and len(sections[current_bucket]) < 20:
                    sections[current_bucket].append(item)

    return sections


def normalize_experience_level(
    raw_level: Optional[str],
    title: str,
    description_text: str,
) -> Tuple[Optional[V0ExperienceLevel], Optional[int], Optional[int]]:
    """Map experience level strictly to the 6 valid V0 enum values + experience-anchored years."""
    years_min: Optional[int] = None
    years_max: Optional[int] = None

    # Anchor years regex to experience context (avoids "15+ years in business" false positives)
    yr_match = _YEARS_EXP_RE.search(description_text.lower())
    if yr_match:
        years_min = int(yr_match.group(1))
        if yr_match.group(2):
            years_max = int(yr_match.group(2))

    combined = " ".join(p for p in (raw_level, title) if p).lower()

    if _EXP_INTERN_RE.search(combined):
        return V0ExperienceLevel.INTERN, years_min, years_max
    if _EXP_EXEC_RE.search(combined):
        return V0ExperienceLevel.EXECUTIVE, years_min, years_max
    if _EXP_MID_SENIOR_RE.search(combined):
        return V0ExperienceLevel.MIDDLE_TO_SENIOR, years_min, years_max
    if _EXP_SENIOR_RE.search(combined):
        return V0ExperienceLevel.SENIOR, years_min, years_max
    if _EXP_ENTRY_RE.search(combined):
        return V0ExperienceLevel.ENTRY, years_min, years_max
    if _EXP_MIDDLE_RE.search(combined):
        return V0ExperienceLevel.MIDDLE, years_min, years_max

    if years_min is not None:
        if years_min <= 1:
            return V0ExperienceLevel.ENTRY, years_min, years_max
        if 2 <= years_min <= 4:
            return V0ExperienceLevel.MIDDLE, years_min, years_max
        if years_min >= 5:
            return V0ExperienceLevel.SENIOR, years_min, years_max

    return None, years_min, years_max


def normalize_commitment(commitment_raw: Optional[str], employment_raw: Optional[str], text: str) -> Optional[str]:
    """Normalize commitment / employment type deterministically (None when unknown)."""
    corpus = " ".join(p for p in (commitment_raw, employment_raw) if p).lower()
    if not corpus:
        corpus = text[:1200].lower()
    if _COMMIT_FULL_RE.search(corpus):
        return "Full-time"
    if _COMMIT_PART_RE.search(corpus):
        return "Part-time"
    if _COMMIT_CONTRACT_RE.search(corpus):
        return "Contract"
    if _COMMIT_INTERN_RE.search(corpus):
        return "Internship"
    return None


def _parse_salary_match(
    m: re.Match[str],
    *,
    trailing_context: str,
) -> Optional[Tuple[Optional[float], Optional[float], str, Optional[str]]]:
    if _NON_SALARY_SUFFIX_RE.search(trailing_context):
        return None
    raw_curr = m.group(1)
    curr = _CURRENCY_SYMBOLS.get(raw_curr, raw_curr.upper())
    low = _parse_number(m.group(2))
    high = _parse_number(m.group(3)) if m.group(3) else None
    period_raw = (m.group(4) or "").lower()
    period = None
    if period_raw in {"year", "yr", "annum"}:
        period = "year"
    elif period_raw in {"month", "mo"}:
        period = "month"
    elif period_raw in {"hour", "hr"}:
        period = "hour"
    # Reject implausibly tiny non-hourly numbers (e.g. "$1 - $5" from "$1 - $5B" or "$2M - $5M")
    if period != "hour" and low is not None and low < 100.0 and (high is None or high < 100.0):
        return None
    return low, high, curr, period


def parse_salary(
    salary_raw: Optional[str],
    salary_min: Optional[float],
    salary_max: Optional[float],
    salary_currency: Optional[str],
    salary_period: Optional[str],
    description_text: str,
) -> Tuple[Optional[float], Optional[float], Optional[str], Optional[str], Optional[str]]:
    """Preserve raw salary display while parsing structured bounds if present."""
    if salary_min is not None or salary_max is not None:
        display = salary_raw
        if not display:
            curr = salary_currency or ""
            if salary_min and salary_max:
                display = f"{curr} {int(salary_min):,} - {int(salary_max):,}".strip()
            else:
                val = salary_min or salary_max
                display = f"{curr} {int(val):,}".strip() if val else None
        return salary_min, salary_max, salary_currency, salary_period, display

    if salary_raw:
        m = _SALARY_PARSE_RE.search(salary_raw)
        if m and not _NON_SALARY_INLINE_RE.search(salary_raw[m.start() : m.end() + 25]):
            parsed = _parse_salary_match(m, trailing_context=salary_raw[m.end() : m.end() + 25])
            if parsed is not None:
                low, high, curr, period = parsed
                return low, high, curr, period, salary_raw
        return None, None, None, None, salary_raw

    for m in _SALARY_DESC_RE.finditer(description_text):
        between = description_text[m.start() : m.end() + 25]
        if _NON_SALARY_INLINE_RE.search(between):
            continue
        parsed = _parse_salary_match(m, trailing_context=description_text[m.end() : m.end() + 25])
        if parsed is not None:
            low, high, curr, period = parsed
            return low, high, curr, period, m.group(0).strip()

    return None, None, None, None, None


def _parse_number(token: Optional[str]) -> Optional[float]:
    if not token:
        return None
    cleaned = token.replace(",", "").strip().lower()
    multiplier = 1000.0 if cleaned.endswith("k") else 1.0
    if multiplier != 1.0:
        cleaned = cleaned[:-1]
    try:
        return float(cleaned) * multiplier
    except ValueError:
        return None


def extract_languages(text: str) -> List[str]:
    lowered = text.lower()
    return [name for name, pat in _LANGUAGE_PATTERNS if pat.search(lowered)]


def extract_timezone(text: str) -> Optional[str]:
    m = _TIMEZONE_RE.search(text)
    return m.group(1).strip() if m else None


def build_job_summary(desc_text: str, max_chars: int = 800) -> Optional[str]:
    """Build a substantive multi-paragraph summary, skipping short heading-only lines ('About Odin', 'What You'll Do?')."""
    if not desc_text:
        return None
    paras: List[str] = []
    total = 0
    for raw_line in desc_text.splitlines():
        line = raw_line.strip()
        if not line:
            continue
        # Skip short section headers ("About Odin", "What You'll Do?", "Join Us!")
        if len(line) < 48 and not line.endswith("."):
            continue
        paras.append(line)
        total += len(line)
        if total >= 260:
            break
    if not paras:
        return desc_text.strip()[:max_chars] or None
    joined = "\n\n".join(paras)
    return joined[:max_chars]


def _score_company_domain_match(
    domain: str,
    *,
    name_compact: str,
    slug_compact: str,
    distinctive_tokens: List[str],
) -> int:
    """Return positive similarity score ONLY when `domain`'s registrable SLD matches the company name or slug."""
    sld = re.sub(r"[^a-z0-9]", "", extract_registrable_domain_label(domain))
    if len(sld) < 4 or sld in _GENERIC_COMPANY_WORDS:
        return 0
    if sld == name_compact:
        return 6
    if sld == slug_compact:
        return 5
    if sld.endswith("hq") and len(sld) >= 6 and sld[:-2] in (name_compact, slug_compact):
        return 4
    if distinctive_tokens == [sld]:
        return 3
    return 0


def extract_company_website(
    raw_html: Optional[str],
    desc_text: str,
    company_name: str,
    source_key: str = "",
) -> Optional[str]:
    """Deterministically extract official company website URL ONLY when registrable domain matches company/slug."""
    from urllib.parse import urlparse

    all_tokens = normalize_company_name(company_name).split()
    distinctive_tokens = [t for t in all_tokens if len(t) >= 4 and t not in _GENERIC_COMPANY_WORDS]
    name_compact = "".join(all_tokens)
    raw_slug = source_key.split(":", 1)[1].lower() if ":" in source_key else ""
    slug_tokens = [t for t in re.split(r"[^a-z0-9]+", raw_slug) if t and t not in {"careers", "jobs"}]
    slug_compact = "".join(slug_tokens)

    decoded_html = _decode_escaped_html(raw_html or "")
    corpus = f"{decoded_html}\n{desc_text}"
    intro_window = desc_text[:700].lower()

    best_domain: Optional[str] = None
    best_score = 0

    for m in _URL_CANDIDATE_RE.finditer(corpus):
        raw_url = m.group(0).rstrip(".,;:!?)")
        dom = normalize_company_domain(raw_url)
        if not dom:
            continue
        name_score = _score_company_domain_match(
            dom,
            name_compact=name_compact,
            slug_compact=slug_compact,
            distinctive_tokens=distinctive_tokens,
        )
        # Mandatory positive name/slug match prevents partner/investor/tech links ("https://openai.com") from leaking!
        if name_score <= 0:
            continue

        try:
            path = (urlparse(raw_url).path or "").strip("/")
        except ValueError:
            path = ""

        score = name_score + (2 if not path else 0) + (2 if dom in intro_window else 0)
        if score > best_score:
            best_score = score
            best_domain = dom

    if best_domain:
        return f"https://{registrable_domain(best_domain)}"

    for m in _EMAIL_DOMAIN_RE.finditer(corpus):
        dom = normalize_company_domain(m.group(1))
        if dom and _score_company_domain_match(
            dom,
            name_compact=name_compact,
            slug_compact=slug_compact,
            distinctive_tokens=distinctive_tokens,
        ) > 0:
            return f"https://{registrable_domain(dom)}"
    return None


def _is_company_about_heading(line: str, company_name: str, source_key: str = "") -> bool:
    if len(line) > 60 or _ROLE_HEADING_RE.match(line):
        return False
    if _EXPLICIT_COMPANY_HEADING_RE.match(line):
        return True
    m = _ABOUT_NAMED_HEADING_RE.match(line)
    if not m:
        return False
    target = m.group(1).strip()
    if _NON_COMPANY_ABOUT_TARGET_RE.match(target):
        return False
    target_tokens = {t for t in normalize_company_name(target).split() if len(t) >= 3 and t not in _GENERIC_COMPANY_WORDS}
    comp_tokens = {t for t in normalize_company_name(company_name).split() if len(t) >= 3}
    if ":" in source_key:
        comp_tokens |= {t for t in re.split(r"[^a-z0-9]+", source_key.split(":", 1)[1].lower()) if len(t) >= 3}
    return bool(target_tokens & comp_tokens)


def extract_company_description(desc_text: str, company_name: str, source_key: str = "") -> Optional[str]:
    """Deterministically extract 'About Us' / 'About <Company>' bio prose (never 'About You' or 'About This Role')."""
    if not desc_text:
        return None
    lines = [ln.strip() for ln in desc_text.splitlines() if ln.strip()]
    for idx, line in enumerate(lines[:15]):
        if _is_company_about_heading(line, company_name, source_key):
            bio_parts: List[str] = []
            total = 0
            for nxt in lines[idx + 1 : idx + 6]:
                if _ROLE_HEADING_RE.match(nxt):
                    break
                if len(nxt) <= 55 and not nxt.endswith("."):
                    if bio_parts:
                        break
                    continue
                if len(nxt) >= 60 and nxt.endswith("."):
                    bio_parts.append(nxt)
                    total += len(nxt)
                    if total >= 220:
                        break
            if bio_parts:
                return "\n\n".join(bio_parts)[:650]

    # Opening prose paragraph introducing the company directly ("At Wellhub...", "Grafana Labs is...")
    comp_low = company_name.strip().lower()
    for line in lines[:3]:
        if _ROLE_HEADING_RE.match(line):
            break
        if len(line) >= 70 and line.endswith(".") and len(comp_low) >= 3 and comp_low in line[:140].lower():
            return line[:650]
    return None


def _truncate(value: Optional[str], max_len: int) -> Optional[str]:
    if value is None:
        return None
    cleaned = value.strip()
    return cleaned[:max_len] if cleaned else None


def _bound_external_id(value: Optional[str]) -> Optional[str]:
    """Ensure external_job_id always fits Postgres VARCHAR(256) deterministically."""
    if value is None:
        return None
    cleaned = value.strip()
    if not cleaned:
        return None
    if len(cleaned) <= 256:
        return cleaned
    return "sha256:" + hashlib.sha256(cleaned.encode("utf-8")).hexdigest()


def _normalize_currency(value: Optional[str]) -> Optional[str]:
    if not value:
        return None
    cleaned = value.strip()
    if cleaned in _CURRENCY_SYMBOLS:
        return _CURRENCY_SYMBOLS[cleaned]
    upper = cleaned.upper()
    return upper if 1 <= len(upper) <= 8 else None


def normalize_raw_job(envelope: RawJobEnvelope) -> NormalizedJobRecord:
    """Deterministically normalize a RawJobEnvelope into a canonical NormalizedJobRecord."""
    json_ld = extract_json_ld_job(envelope.description_html)
    html_text = html_to_clean_text(envelope.description_html)
    raw_text = html_to_clean_text(envelope.description_raw) if "<" in envelope.description_raw else envelope.description_raw.strip()

    # Always prefer the richer full text so 1-sentence feed excerpts never shadow full HTML JDs
    desc_text = html_text if len(html_text) >= len(raw_text) else raw_text
    if not desc_text and isinstance(json_ld.get("description"), str):
        desc_text = html_to_clean_text(str(json_ld["description"]))

    canonical_source_url = canonicalize_url(envelope.posting_url)
    canonical_apply_url = canonicalize_url(envelope.application_url)

    company_name = envelope.company_raw.strip()
    if not company_name and isinstance(json_ld.get("hiringOrganization"), dict):
        company_name = str(json_ld["hiringOrganization"].get("name") or "").strip()
    if not company_name:
        raise ValueError("Missing required company_name.")

    title = envelope.title_raw.strip()
    if not title and isinstance(json_ld.get("title"), str):
        title = str(json_ld["title"]).strip()
    if not title:
        raise ValueError("Missing required job title.")

    sections = extract_sections(envelope.description_html, desc_text)
    occupation = classify_occupation(
        title=title,
        source_category=envelope.source_category,
        department=envelope.department_raw,
        tags=envelope.tags_raw,
    )
    skills = extract_skills(f"{title}\n{desc_text}", envelope.tags_raw)
    exp_level, yr_min, yr_max = normalize_experience_level(envelope.experience_raw, title, desc_text)
    commitment = normalize_commitment(envelope.commitment_raw, envelope.employment_type_raw, desc_text)
    work_mode = detect_work_mode(envelope.location_raw, title, desc_text, envelope.work_mode_hint)
    geography = extract_geography_facts(
        envelope.location_raw,
        title,
        desc_text,
        country_code_hint=envelope.country_code_hint,
    )
    sal_min, sal_max, sal_curr, sal_period, sal_display = parse_salary(
        envelope.salary_raw,
        envelope.salary_min,
        envelope.salary_max,
        _normalize_currency(envelope.salary_currency),
        envelope.salary_period,
        desc_text,
    )

    summary = build_job_summary(desc_text)

    comp_website = envelope.company_website_raw or (
        None
        if envelope.is_aggregator
        else extract_company_website(envelope.description_html, desc_text, company_name, envelope.source_key)
    )
    comp_desc = html_to_clean_text(envelope.company_description_raw) if (envelope.company_description_raw and "<" in envelope.company_description_raw) else envelope.company_description_raw
    if not comp_desc and not envelope.is_aggregator:
        comp_desc = extract_company_description(desc_text, company_name, envelope.source_key)

    company_norm = normalize_company_name(company_name)
    company_domain = normalize_company_domain(comp_website)
    company_ext_id = envelope.company_external_id or company_domain or company_norm

    provenance: Dict[str, FieldProvenance] = {
        "title": FieldProvenance(method="source", evidence=title[:120], extractor_version=EXTRACTOR_VERSION),
        "occupation_category": FieldProvenance(
            method="rule",
            evidence=occupation.evidence or envelope.source_category,
            extractor_version=EXTRACTOR_VERSION,
        ),
        "work_mode": FieldProvenance(
            method="source" if envelope.work_mode_hint else "rule",
            evidence=envelope.work_mode_hint or envelope.location_raw,
            extractor_version=EXTRACTOR_VERSION,
        ),
        "geography": FieldProvenance(
            method="rule",
            evidence="; ".join(geography.evidence[:5]) if geography.evidence else envelope.location_raw,
            extractor_version=EXTRACTOR_VERSION,
        ),
    }

    record = NormalizedJobRecord(
        source_key=envelope.source_key,
        adapter=envelope.adapter,
        source_record_id=_bound_external_id(envelope.source_record_id),
        canonical_source_job_url=canonical_source_url,
        private_application_url=canonical_apply_url,
        is_aggregator=envelope.is_aggregator,
        verified_on_ats=envelope.verified_on_ats,
        aggregator_employer_name=company_name if envelope.is_aggregator else None,
        etag=_truncate(envelope.etag, 256),
        source_posted_at=envelope.posted_at,
        source_updated_at=envelope.updated_at,
        raw_content_hash=envelope.raw_hash,
        normalized_content_hash="pending",
        company_name=company_name,
        company_normalized_name=company_norm,
        company_external_id=_bound_external_id(company_ext_id) or company_norm[:256],
        company_website_url=comp_website,
        company_normalized_domain=_truncate(company_domain, 255),
        company_description=comp_desc,
        company_industry=_truncate(envelope.company_industry_raw, 128),
        company_size_band=_truncate(envelope.company_size_raw, 64),
        company_email=_truncate(envelope.company_email_raw, 255),
        company_phone=_truncate(envelope.company_phone_raw, 64),
        title=title,
        summary=summary,
        description_html=envelope.description_html,
        description_text=desc_text,
        responsibilities=sections["responsibilities"],
        requirements=sections["requirements"],
        preferred_qualifications=sections["preferred"],
        skills=skills,
        languages=extract_languages(desc_text),
        occupation_category=occupation.occupation_category,
        role_family=_truncate(occupation.role_family, 128),
        specialization_tags=occupation.specialization_tags,
        source_category=_truncate(envelope.source_category, 128),
        taxonomy_version=occupation.taxonomy_version,
        is_tech_role=occupation.is_tech_role,
        experience_level=exp_level,
        experience_years_min=yr_min,
        experience_years_max=yr_max,
        employment_type=_truncate(envelope.employment_type_raw, 64),
        commitment_type=_truncate(commitment, 64),
        work_mode=work_mode,
        geography=geography,
        salary_min=sal_min,
        salary_max=sal_max,
        salary_currency=_normalize_currency(sal_curr),
        salary_period=_truncate(sal_period, 16),
        salary_display=sal_display,
        application_deadline=_truncate(envelope.application_deadline_raw, 64),
        timezone=_truncate(extract_timezone(desc_text), 64),
        benefits=sections["benefits"],
        source_status=envelope.source_status,
        extraction_method="deterministic",
        field_provenance=provenance,
    )
    return record.refresh_content_hash()
