"""Automatic ATS Board Discovery & Lightweight Live Verification Lane.

Zero hardcoded company lists required:
1. Pluggable `LeadDiscoveryProvider` implementations discover company ATS slugs automatically:
   - `HNAlgoliaLeadProvider`: official free Hacker News Algolia JSON API returning fresh
     startup hiring posts linking directly to Ashby, Greenhouse, Lever (US & EU), Workable, and SmartRecruiters.
   - `RobotsSitemapLeadProvider`: reads `robots.txt` -> declared `Sitemap:` XML / `.xml.gz` indexes
     on public remote job boards (with streaming decompressed byte caps, bounded fetch attempts,
     and same-host SSRF guards) to discover remote-hiring company slugs.
   - `BraveSearchLeadProvider` (optional): official Brave Search API queries when
     `BRAVE_SEARCH_API_KEY` is configured.
2. `probe_ats_board_candidate`: hits lightweight public ATS APIs (including EU Lever `api.eu.lever.co`)
   and classifies outcomes cleanly into `verified`, `empty` (200 with 0 jobs), `not_found` (404/410),
   and `transient_error` (429/5xx/timeout/network/size-cap) so transient errors NEVER permanently blacklist valid companies.
3. `discover_and_persist_boards`: DRY coordinator skipping already-known keys, distributing probe budget
   fairly across providers/ATS queries, promoting verified boards to `ingestion.job_sources`, and
   persisting only definitive `not_found`/`empty` slugs disabled.
"""

from __future__ import annotations

from dataclasses import dataclass
import gzip
import html
import io
from itertools import zip_longest
import logging
import re
from typing import Dict, List, Optional, Protocol, Sequence, Set, Tuple
from urllib.parse import quote, quote_plus, unquote, urlparse

import httpx

from .adapters.base import BoundedHttpClient
from .schemas import SourceConfig
from .store.base import CanonicalStore

logger = logging.getLogger(__name__)

MAX_DECOMPRESSED_SITEMAP_BYTES = 12 * 1024 * 1024  # 12 MB hard cap against gzip bombs

# Patterns matching direct public ATS board URLs: (adapter, is_eu_lever, compiled_regex)
_ATS_URL_PATTERNS: Tuple[Tuple[str, bool, re.Pattern[str]], ...] = (
    (
        "greenhouse",
        False,
        re.compile(r"https?://(?:boards|job-boards)\.greenhouse\.io/([a-zA-Z0-9_-]{2,64})(?:/jobs/(\d+))?", re.IGNORECASE),
    ),
    (
        "lever",
        True,
        re.compile(r"https?://jobs\.eu\.lever\.co/([a-zA-Z0-9_-]{2,64})(?:/([a-f0-9-]{8,64}))?", re.IGNORECASE),
    ),
    (
        "lever",
        False,
        re.compile(r"https?://jobs\.lever\.co/([a-zA-Z0-9_-]{2,64})(?:/([a-f0-9-]{8,64}))?", re.IGNORECASE),
    ),
    (
        "ashby",
        False,
        re.compile(
            r"https?://jobs\.ashbyhq\.com/((?:[a-zA-Z0-9_.-]|%[0-9a-fA-F]{2}){2,96})(?:/([a-f0-9-]{8,64}))?",
            re.IGNORECASE,
        ),
    ),
    (
        "workable",
        False,
        re.compile(r"https?://apply\.workable\.com/([a-zA-Z0-9_-]{2,64})(?:/j/([a-zA-Z0-9]+))?", re.IGNORECASE),
    ),
    (
        "smartrecruiters",
        False,
        re.compile(r"https?://jobs\.smartrecruiters\.com/([a-zA-Z0-9_-]{2,64})(?:/([0-9a-zA-Z-]+))?", re.IGNORECASE),
    ),
)

_IGNORED_SLUGS = frozenset(
    {"embed", "api", "jobs", "apply", "careers", "v0", "v1", "search", "login", "tech", "companies"}
)
_SITEMAP_LOC_RE = re.compile(r"<loc>\s*([^<]+?)\s*</loc>", re.IGNORECASE)
# Match direct company profile URLs (/companies/<slug>), NOT deeper filter subpaths (/companies/tech/python)
_COMPANY_SLUG_URL_RE = re.compile(r"https?://[^/\s<]+/companies/([a-zA-Z0-9_-]{2,48})/?(?:\?|#|$)", re.IGNORECASE)
_SAFE_SLUG_RE = re.compile(r"^[a-zA-Z0-9_.\- ]+$")


def _sanitize_board_slug(raw_slug: str) -> Optional[str]:
    """Decode URL-encoded slugs (e.g. `Scale%20Army%20Careers`), strip trailing punctuation, and block traversal."""
    decoded = unquote(raw_slug).strip().rstrip(".")
    slug = re.sub(r" +", " ", decoded)
    if len(slug) < 2 or len(slug) > 64:
        return None
    if not _SAFE_SLUG_RE.match(slug):
        return None
    if ".." in slug or slug.startswith(".") or slug.endswith("."):
        return None
    if slug.lower() in _IGNORED_SLUGS:
        return None
    return slug


def _humanize_board_slug(slug: str) -> str:
    """Convert raw lowercase hyphen/underscore slugs ('charge-robotics') to clean display names."""
    if any(ch.isupper() for ch in slug):
        return slug
    parts = [p for p in re.split(r"[-_]+", slug.strip()) if p]
    return " ".join(p.capitalize() for p in parts) if parts else slug


def _safe_gunzip(raw_bytes: bytes, max_bytes: int = MAX_DECOMPRESSED_SITEMAP_BYTES) -> Optional[bytes]:
    """Stream-decompress gzip payload with a hard output byte cap to prevent gzip bombs."""
    chunks: List[bytes] = []
    total = 0
    try:
        with gzip.GzipFile(fileobj=io.BytesIO(raw_bytes)) as gz:
            while True:
                chunk = gz.read(65536)
                if not chunk:
                    break
                total += len(chunk)
                if total > max_bytes:
                    logger.warning("Aborting sitemap decompression: exceeded %d bytes cap.", max_bytes)
                    return None
                chunks.append(chunk)
    except Exception:
        return None
    return b"".join(chunks)


@dataclass(frozen=True)
class DiscoveredBoardCandidate:
    adapter: str
    board_token: str
    company_hint: Optional[str] = None
    ats_job_id: Optional[str] = None
    discovered_from: str = "aggregator"
    feed_url: Optional[str] = None

    @property
    def source_key(self) -> str:
        return f"{self.adapter}:{self.board_token.lower()}"


@dataclass(frozen=True)
class BoardProbeResult:
    candidate: DiscoveredBoardCandidate
    status: str  # "verified" | "empty" | "not_found" | "transient_error"
    source_config: Optional[SourceConfig] = None


@dataclass(frozen=True)
class DiscoverySummary:
    """Self-explanatory summary of an automatic ATS board discovery pass."""

    candidate_urls_found: int = 0
    boards_checked: int = 0
    active_boards_saved: int = 0
    inactive_boards_skipped: int = 0
    transient_errors: int = 0
    saved_sources: Tuple[SourceConfig, ...] = ()

    @property
    def candidates_seen(self) -> int:
        return self.candidate_urls_found

    @property
    def probed(self) -> int:
        return self.boards_checked

    @property
    def promoted(self) -> int:
        return self.active_boards_saved

    @property
    def disabled(self) -> int:
        return self.inactive_boards_skipped

    @property
    def promoted_sources(self) -> Tuple[SourceConfig, ...]:
        return self.saved_sources

    def to_dict(self) -> Dict[str, object]:
        return {
            "candidate_urls_found": self.candidate_urls_found,
            "boards_checked": self.boards_checked,
            "active_boards_saved": self.active_boards_saved,
            "inactive_boards_skipped": self.inactive_boards_skipped,
            "transient_errors": self.transient_errors,
            "saved_source_keys": [s.source_key for s in self.saved_sources],
        }


class LeadDiscoveryProvider(Protocol):
    """Pluggable lead-discovery port returning candidate `(adapter, board_token)` entries."""

    provider_name: str

    def discover(
        self,
        http: BoundedHttpClient,
        *,
        max_candidates: int = 50,
        known_source_keys: Optional[Set[str]] = None,
    ) -> List[DiscoveredBoardCandidate]: ...


def extract_ats_candidates_from_text(
    text: str,
    *,
    company_hint: Optional[str] = None,
    discovered_from: str = "aggregator",
) -> List[DiscoveredBoardCandidate]:
    """Extract unique `(adapter, board_token)` ATS candidates from URLs or HTML/text."""
    if not text:
        return []
    found: List[DiscoveredBoardCandidate] = []
    seen: Set[Tuple[str, str]] = set()
    for adapter_name, is_eu_lever, pattern in _ATS_URL_PATTERNS:
        for match in pattern.finditer(text):
            slug = _sanitize_board_slug(match.group(1))
            if not slug:
                continue
            job_id = match.group(2).strip() if match.lastindex and match.lastindex >= 2 and match.group(2) else None
            key = (adapter_name, slug.lower())
            if key in seen:
                continue
            seen.add(key)
            feed_url = f"https://api.eu.lever.co/v0/postings/{quote(slug, safe='')}" if is_eu_lever else None
            found.append(
                DiscoveredBoardCandidate(
                    adapter=adapter_name,
                    board_token=slug,
                    company_hint=company_hint,
                    ats_job_id=job_id,
                    discovered_from=discovered_from,
                    feed_url=feed_url,
                )
            )
    return found


# ------------------------------------------------------------------
# Built-in Zero-Hardcoding Lead Discovery Providers (Ports & Adapters)
# ------------------------------------------------------------------


class HNAlgoliaLeadProvider:
    """Official free Hacker News Algolia API discovering fresh startup ATS links across all 5 Tier-1 ATS."""

    provider_name = "hn_algolia"
    _QUERIES: Tuple[str, ...] = (
        "jobs.ashbyhq.com",
        "job-boards.greenhouse.io",
        "boards.greenhouse.io",
        "jobs.lever.co",
        "jobs.eu.lever.co",
        "apply.workable.com",
        "jobs.smartrecruiters.com",
    )

    def __init__(self, hits_per_query: int = 40) -> None:
        self.hits_per_query = max(5, min(hits_per_query, 100))

    def discover(
        self,
        http: BoundedHttpClient,
        *,
        max_candidates: int = 50,
        known_source_keys: Optional[Set[str]] = None,
    ) -> List[DiscoveredBoardCandidate]:
        known = known_source_keys or set()
        found: List[DiscoveredBoardCandidate] = []
        seen: Set[str] = set()
        # Fair per-query quota prevents query #1 (Ashby) from starving Greenhouse/Lever/Workable/SmartRecruiters
        per_query_cap = max(3, (max_candidates + len(self._QUERIES) - 1) // len(self._QUERIES))

        for q in self._QUERIES:
            if len(found) >= max_candidates:
                break
            url = (
                f"https://hn.algolia.com/api/v1/search_by_date"
                f"?query={quote_plus(q)}&tags=comment&hitsPerPage={self.hits_per_query}"
            )
            try:
                data, _, _ = http.get_json(
                    url,
                    timeout_seconds=12.0,
                    max_bytes=2 * 1024 * 1024,
                    min_interval_seconds=0.5,
                    allowed_host_suffix="hn.algolia.com",
                )
            except Exception as exc:
                logger.warning("HNAlgoliaLeadProvider query %s failed: %s", q, type(exc).__name__)
                continue

            hits = data.get("hits") if isinstance(data, dict) else None
            if not isinstance(hits, list):
                continue
            corpus = html.unescape("\n".join(str(h.get("comment_text") or "") for h in hits if isinstance(h, dict)))
            added_this_query = 0
            for cand in extract_ats_candidates_from_text(corpus, discovered_from=self.provider_name):
                if cand.source_key in known or cand.source_key in seen:
                    continue
                seen.add(cand.source_key)
                found.append(cand)
                added_this_query += 1
                if added_this_query >= per_query_cap or len(found) >= max_candidates:
                    break
        return found


class RobotsSitemapLeadProvider:
    """Discovers remote-hiring company slugs via `robots.txt` -> declared `Sitemap:` XML / `.xml.gz` files."""

    provider_name = "robots_sitemap"
    _DEFAULT_HOSTS: Tuple[str, ...] = ("https://himalayas.app",)
    _ATS_PROBE_ORDER: Tuple[str, ...] = ("ashby", "greenhouse", "lever")

    def __init__(
        self,
        hosts: Optional[Sequence[str]] = None,
        *,
        max_sitemaps_per_host: int = 5,
        max_queue_size: int = 30,
    ) -> None:
        self.hosts = tuple(hosts) if hosts is not None else self._DEFAULT_HOSTS
        self.max_sitemaps_per_host = max(1, max_sitemaps_per_host)
        self.max_queue_size = max(5, max_queue_size)

    @staticmethod
    def _sitemap_priority(url: str) -> Tuple[int, str]:
        low = url.lower()
        if re.search(r"sitemap[-_]?companies\d+\.xml", low):
            return (0, low)
        if re.search(r"sitemap[-_]?companies\.xml", low):
            return (1, low)
        if "compan" in low and not any(
            noise in low
            for noise in (
                "filter",
                "benefit",
                "salary",
                "salar",
                "location",
                "market",
                "tech",
                "example",
                "tag",
                "categor",
                "industr",
                "size",
                "countr",
            )
        ):
            return (2, low)
        if "job" in low and not any(noise in low for noise in ("filter", "categor", "tag", "location", "salar")):
            return (3, low)
        return (4, low)

    def discover(
        self,
        http: BoundedHttpClient,
        *,
        max_candidates: int = 30,
        known_source_keys: Optional[Set[str]] = None,
    ) -> List[DiscoveredBoardCandidate]:
        known = known_source_keys or set()
        found: List[DiscoveredBoardCandidate] = []
        seen: Set[str] = set()

        for raw_host in self.hosts:
            if len(found) >= max_candidates:
                break
            host_root = raw_host.rstrip("/")
            hostname = (urlparse(host_root).hostname or "").lower()
            if not hostname:
                continue

            try:
                robots_txt, status = http.get_text(
                    f"{host_root}/robots.txt",
                    timeout_seconds=10.0,
                    max_bytes=256 * 1024,
                    min_interval_seconds=0.5,
                    allowed_host_suffix=hostname,
                )
            except Exception as exc:
                logger.warning("robots.txt fetch failed for %s: %s", hostname, type(exc).__name__)
                continue

            if status != 200:
                continue

            sitemap_urls: List[str] = []
            for raw_line in robots_txt.splitlines():
                # Strip inline `#` comments per robots.txt spec
                line = raw_line.split("#", 1)[0].strip()
                if line.lower().startswith("sitemap:"):
                    sm = line.split(":", 1)[1].strip()
                    if sm:
                        sitemap_urls.append(sm)
            sitemap_urls.sort(key=self._sitemap_priority)

            attempts = 0
            queue = list(dict.fromkeys(sitemap_urls))[: self.max_queue_size]
            visited: Set[str] = set()
            while queue and attempts < self.max_sitemaps_per_host and len(found) < max_candidates:
                sm_url = queue.pop(0)
                if sm_url in visited:
                    continue
                visited.add(sm_url)
                # Count EVERY attempt (even 404/network error) to prevent runaway loops on broken sitemapindexes!
                attempts += 1
                try:
                    raw_bytes, sm_status = http.get_bytes(
                        sm_url,
                        timeout_seconds=12.0,
                        max_bytes=3 * 1024 * 1024,
                        min_interval_seconds=0.5,
                        allowed_host_suffix=hostname,
                    )
                except Exception as exc:
                    logger.debug("Sitemap fetch failed for %s: %s", sm_url, type(exc).__name__)
                    continue

                if sm_status != 200 or not raw_bytes:
                    continue

                if sm_url.lower().endswith(".gz") or raw_bytes[:2] == b"\x1f\x8b":
                    decompressed = _safe_gunzip(raw_bytes)
                    if decompressed is None:
                        continue
                    xml_text = decompressed.decode("utf-8", errors="replace")
                else:
                    xml_text = raw_bytes.decode("utf-8", errors="replace")

                locs = [html.unescape(loc.strip()) for loc in _SITEMAP_LOC_RE.findall(xml_text) if loc.strip()]

                # If this is a <sitemapindex>, merge child sitemaps and re-sort by priority so
                # numbered company <urlset> files (e.g. sitemap-companies1.xml.gz) jump ahead of noise!
                if "<sitemapindex" in xml_text[:500].lower():
                    children = [u for u in locs if u not in visited and u not in queue]
                    combined = children + queue
                    combined.sort(key=self._sitemap_priority)
                    queue = combined[: self.max_queue_size]
                    continue

                locs_corpus = "\n".join(locs)

                # 1. Extract any direct ATS URLs in the sitemap first
                for cand in extract_ats_candidates_from_text(locs_corpus, discovered_from=f"sitemap:{hostname}"):
                    if cand.source_key in known or cand.source_key in seen:
                        continue
                    seen.add(cand.source_key)
                    found.append(cand)
                    if len(found) >= max_candidates:
                        break

                # 2. Extract company slugs from clean `<loc>` URLs (e.g. /companies/<slug>), skipping self-profile slug
                clean_host = hostname[4:] if hostname.startswith("www.") else hostname
                host_brand = clean_host.split(".")[0].lower()
                slugs_seen: Set[str] = set()
                for loc_url in locs:
                    if len(found) >= max_candidates:
                        break
                    m = _COMPANY_SLUG_URL_RE.match(loc_url)
                    if not m:
                        continue
                    slug = _sanitize_board_slug(m.group(1).lower())
                    if not slug or slug == host_brand or slug in slugs_seen:
                        continue
                    slugs_seen.add(slug)
                    for ats in self._ATS_PROBE_ORDER:
                        cand = DiscoveredBoardCandidate(
                            adapter=ats,
                            board_token=slug,
                            company_hint=None,
                            discovered_from=f"robots_sitemap:{hostname}",
                        )
                        if cand.source_key in known or cand.source_key in seen:
                            continue
                        seen.add(cand.source_key)
                        found.append(cand)
                        if len(found) >= max_candidates:
                            break

        return found


class BraveSearchLeadProvider:
    """Optional official Brave Search API lead provider (activated when BRAVE_SEARCH_API_KEY is set)."""

    provider_name = "brave_search"
    _QUERIES: Tuple[str, ...] = (
        'site:jobs.ashbyhq.com "remote"',
        'site:job-boards.greenhouse.io "remote" ("worldwide" OR "EMEA" OR "Africa")',
        'site:boards.greenhouse.io "remote" ("worldwide" OR "EMEA" OR "Africa")',
        'site:jobs.lever.co "remote" ("worldwide" OR "EMEA" OR "Africa")',
    )

    def __init__(self, api_key: str, count_per_query: int = 20) -> None:
        self._api_key = api_key
        self.count_per_query = max(5, min(count_per_query, 20))

    def discover(
        self,
        http: BoundedHttpClient,
        *,
        max_candidates: int = 50,
        known_source_keys: Optional[Set[str]] = None,
    ) -> List[DiscoveredBoardCandidate]:
        known = known_source_keys or set()
        found: List[DiscoveredBoardCandidate] = []
        seen: Set[str] = set()
        per_query_cap = max(3, (max_candidates + len(self._QUERIES) - 1) // len(self._QUERIES))

        for q in self._QUERIES:
            if len(found) >= max_candidates:
                break
            url = f"https://api.search.brave.com/res/v1/web/search?q={quote_plus(q)}&count={self.count_per_query}"
            try:
                data, _, _ = http.get_json(
                    url,
                    timeout_seconds=12.0,
                    max_bytes=1 * 1024 * 1024,
                    min_interval_seconds=1.1,
                    headers={"X-Subscription-Token": self._api_key},
                    allowed_host_suffix="api.search.brave.com",
                )
            except Exception as exc:
                logger.warning("BraveSearchLeadProvider query failed: %s", type(exc).__name__)
                continue

            results = ((data.get("web") or {}).get("results") or []) if isinstance(data, dict) else []
            urls_text = "\n".join(str(r.get("url") or "") for r in results if isinstance(r, dict))
            added_this_query = 0
            for cand in extract_ats_candidates_from_text(urls_text, discovered_from=self.provider_name):
                if cand.source_key in known or cand.source_key in seen:
                    continue
                seen.add(cand.source_key)
                found.append(cand)
                added_this_query += 1
                if added_this_query >= per_query_cap or len(found) >= max_candidates:
                    break
        return found


# ------------------------------------------------------------------
# Lightweight Live ATS Probing & Persistence into ingestion.job_sources
# ------------------------------------------------------------------


def _lightweight_probe_spec(
    adapter: str,
    token: str,
    *,
    feed_url: Optional[str] = None,
) -> Optional[Tuple[str, str, int]]:
    """Return `(probe_url, allowed_host_suffix, max_bytes)` for a sanitized ATS board token."""
    clean = _sanitize_board_slug(token)
    if not clean:
        return None
    enc = quote(clean, safe="")
    if adapter == "greenhouse":
        return f"https://boards-api.greenhouse.io/v1/boards/{enc}/jobs?content=false", "boards-api.greenhouse.io", 2 * 1024 * 1024
    if adapter == "lever":
        if feed_url and "api.eu.lever.co" in feed_url.lower():
            return f"https://api.eu.lever.co/v0/postings/{enc}?mode=json&limit=1", "api.eu.lever.co", 2 * 1024 * 1024
        return f"https://api.lever.co/v0/postings/{enc}?mode=json&limit=1", "api.lever.co", 2 * 1024 * 1024
    if adapter == "ashby":
        # Ashby has no ?limit=1/?content=false parameter; match 15 MB SourceConfig ceiling so large boards promote!
        return f"https://api.ashbyhq.com/posting-api/job-board/{enc}", "api.ashbyhq.com", 15 * 1024 * 1024
    if adapter == "workable":
        return f"https://apply.workable.com/api/v1/widget/accounts/{enc}", "apply.workable.com", 2 * 1024 * 1024
    if adapter == "smartrecruiters":
        return f"https://api.smartrecruiters.com/v1/companies/{enc}/postings?limit=1&offset=0", "api.smartrecruiters.com", 2 * 1024 * 1024
    return None


def _extract_probe_count_and_company(adapter: str, data: object) -> Tuple[int, Optional[str]]:
    if adapter == "greenhouse" and isinstance(data, dict) and isinstance(data.get("jobs"), list):
        name = str(data.get("name") or "").strip() or None
        return len(data["jobs"]), name
    if adapter == "lever" and isinstance(data, list):
        return len(data), None
    if adapter == "ashby" and isinstance(data, dict) and isinstance(data.get("jobs"), list):
        name = str(data.get("organizationName") or data.get("title") or "").strip() or None
        return len(data["jobs"]), name
    if adapter == "workable" and isinstance(data, dict) and isinstance(data.get("jobs"), list):
        name = str(data.get("name") or "").strip() or None
        return len(data["jobs"]), name
    if adapter == "smartrecruiters" and isinstance(data, dict) and isinstance(data.get("content"), list):
        items = data["content"]
        comp = None
        if items and isinstance(items[0], dict):
            comp_obj = items[0].get("company")
            if isinstance(comp_obj, dict):
                comp = str(comp_obj.get("name") or "").strip() or None
        return len(items), comp
    return 0, None


def probe_ats_board_candidate(
    candidate: DiscoveredBoardCandidate,
    http: BoundedHttpClient,
    *,
    timeout_seconds: float = 10.0,
) -> BoardProbeResult:
    """Lightweight live ATS probe distinguishing definitive `not_found`/`empty` from `transient_error`."""
    spec = _lightweight_probe_spec(candidate.adapter, candidate.board_token, feed_url=candidate.feed_url)
    if not spec:
        return BoardProbeResult(candidate=candidate, status="not_found")
    probe_url, allowed_host, max_bytes = spec

    try:
        data, status_code, _ = http.get_json(
            probe_url,
            timeout_seconds=timeout_seconds,
            max_bytes=max_bytes,
            min_interval_seconds=0.5,
            allowed_host_suffix=allowed_host,
        )
    except httpx.HTTPStatusError as exc:
        code = exc.response.status_code if exc.response is not None else 0
        if code in {404, 410}:
            return BoardProbeResult(candidate=candidate, status="not_found")
        return BoardProbeResult(candidate=candidate, status="transient_error")
    except Exception as exc:
        logger.debug("ATS verification probe transient error for %s: %s", candidate.source_key, type(exc).__name__)
        return BoardProbeResult(candidate=candidate, status="transient_error")

    if status_code != 200:
        return BoardProbeResult(candidate=candidate, status="transient_error")

    count, api_company = _extract_probe_count_and_company(candidate.adapter, data)
    if count < 1:
        return BoardProbeResult(candidate=candidate, status="empty")

    verified = SourceConfig(
        source_key=candidate.source_key,
        adapter=candidate.adapter,
        source_kind="ats",
        enabled=True,
        board_token=candidate.board_token,
        feed_url=candidate.feed_url,
        company_name=candidate.company_hint or api_company or _humanize_board_slug(candidate.board_token),
        is_aggregator=False,
        max_pages=5,
        timeout_seconds=timeout_seconds,
        min_request_interval_seconds=0.5,
        terms_status=f"live_verified_ats_from:{candidate.discovered_from}",
    )
    return BoardProbeResult(candidate=candidate, status="verified", source_config=verified)


def verify_ats_board_candidate(
    candidate: DiscoveredBoardCandidate,
    http: BoundedHttpClient,
    *,
    timeout_seconds: float = 10.0,
) -> Optional[SourceConfig]:
    """Convenience wrapper returning the verified SourceConfig or None."""
    return probe_ats_board_candidate(candidate, http, timeout_seconds=timeout_seconds).source_config


def discover_and_persist_boards(
    candidates: Sequence[DiscoveredBoardCandidate],
    store: CanonicalStore,
    http: BoundedHttpClient,
    *,
    max_probes: int = 25,
    known_source_keys: Optional[Set[str]] = None,
    verified_board_slugs: Optional[Set[str]] = None,
) -> DiscoverySummary:
    """Probe novel ATS board candidates and persist active/inactive boards in `ingestion.job_sources`."""
    # Always copy caller's set so caller state is never mutated unexpectedly in place
    known = set(known_source_keys) if known_source_keys is not None else store.list_all_job_source_keys()
    boards_checked = 0
    active_boards_saved = 0
    inactive_boards_skipped = 0
    transient_errors = 0
    saved_list: List[SourceConfig] = []
    # Seed from already-enabled DB ATS boards so Run 2+ never wastes probes guessing alternate ATS platforms
    # for companies that already verified on Ashby/Greenhouse/Lever in an earlier run!
    verified_sitemap_slugs: Set[str] = {s.lower() for s in (verified_board_slugs or set())}

    for cand in candidates:
        if cand.source_key in known:
            continue
        slug_key = cand.board_token.lower()
        if cand.discovered_from.startswith("robots_sitemap:") and slug_key in verified_sitemap_slugs:
            continue
        if boards_checked >= max_probes:
            break
        boards_checked += 1

        probe = probe_ats_board_candidate(cand, http)
        if probe.status == "verified" and probe.source_config is not None:
            known.add(cand.source_key)
            if cand.discovered_from.startswith("robots_sitemap:"):
                verified_sitemap_slugs.add(slug_key)
            if store.upsert_job_source(probe.source_config, discovered_from=cand.discovered_from):
                active_boards_saved += 1
                saved_list.append(probe.source_config)
                logger.info(
                    "Saved live-verified ATS board %s from %s",
                    probe.source_config.source_key,
                    cand.discovered_from,
                )
        elif probe.status in {"not_found", "empty"}:
            # Record definitive 404/empty slugs disabled so future runs never waste probe budget on them
            known.add(cand.source_key)
            disabled_cfg = SourceConfig(
                source_key=cand.source_key,
                adapter=cand.adapter,
                source_kind="ats",
                enabled=False,
                board_token=cand.board_token,
                feed_url=cand.feed_url,
                company_name=cand.company_hint or _humanize_board_slug(cand.board_token),
                is_aggregator=False,
                terms_status=f"probe_{probe.status}_from:{cand.discovered_from}",
            )
            if store.upsert_job_source(disabled_cfg, discovered_from=cand.discovered_from):
                inactive_boards_skipped += 1
        else:
            # Transient 429/5xx/timeout/size-cap: DO NOT permanently blacklist the board!
            transient_errors += 1

    return DiscoverySummary(
        candidate_urls_found=len(candidates),
        boards_checked=boards_checked,
        active_boards_saved=active_boards_saved,
        inactive_boards_skipped=inactive_boards_skipped,
        transient_errors=transient_errors,
        saved_sources=tuple(saved_list),
    )


def collect_provider_candidates(
    providers: Sequence[LeadDiscoveryProvider],
    http: BoundedHttpClient,
    *,
    max_candidates: int = 60,
    known_source_keys: Optional[Set[str]] = None,
    verified_board_slugs: Optional[Set[str]] = None,
) -> List[DiscoveredBoardCandidate]:
    """Collect and round-robin interleave novel candidates fairly across all lead providers.

    Interleaving ensures Provider #1 (e.g. HN Algolia) never starves Provider #2
    (e.g. robots.txt company sitemaps) when `max_probes < len(candidates)`.
    """
    if not providers or max_candidates <= 0:
        return []
    known = set(known_source_keys or set())
    sitemap_verified_keys = {
        f"{ats}:{slug.lower()}"
        for slug in (verified_board_slugs or set())
        for ats in RobotsSitemapLeadProvider._ATS_PROBE_ORDER
    }
    seen: Set[str] = set()
    per_provider_cap = max(5, (max_candidates + len(providers) - 1) // len(providers))
    provider_batches: List[List[DiscoveredBoardCandidate]] = []

    for provider in providers:
        pname = getattr(provider, "provider_name", type(provider).__name__)
        provider_known = (known | seen | sitemap_verified_keys) if pname == "robots_sitemap" else (known | seen)
        try:
            items = provider.discover(
                http,
                max_candidates=per_provider_cap,
                known_source_keys=provider_known,
            )
        except Exception as exc:
            logger.warning("Lead provider %s failed: %s", pname, type(exc).__name__)
            continue

        batch: List[DiscoveredBoardCandidate] = []
        for cand in items:
            if cand.source_key in known or cand.source_key in seen:
                continue
            if cand.discovered_from.startswith("robots_sitemap:") and cand.source_key in sitemap_verified_keys:
                continue
            seen.add(cand.source_key)
            batch.append(cand)
            if len(batch) >= per_provider_cap:
                break
        if batch:
            provider_batches.append(batch)

    interleaved: List[DiscoveredBoardCandidate] = []
    for row in zip_longest(*provider_batches):
        for cand in row:
            if cand is not None:
                interleaved.append(cand)
                if len(interleaved) >= max_candidates:
                    return interleaved
    return interleaved


def run_board_discovery(
    providers: Sequence[LeadDiscoveryProvider],
    store: CanonicalStore,
    http: BoundedHttpClient,
    *,
    max_probes: int = 25,
) -> DiscoverySummary:
    """Single DRY entrypoint collecting novel candidates across providers and persisting live ATS boards."""
    if max_probes <= 0 or not providers:
        return DiscoverySummary()
    known_keys = store.list_all_job_source_keys()
    verified_slugs = {
        s.board_token.strip().lower()
        for s in store.list_enabled_job_sources()
        if s.board_token and not s.is_aggregator
    }
    candidates = collect_provider_candidates(
        providers,
        http,
        max_candidates=max_probes * 3,
        known_source_keys=known_keys,
        verified_board_slugs=verified_slugs,
    )
    if not candidates:
        return DiscoverySummary()
    return discover_and_persist_boards(
        candidates,
        store,
        http,
        max_probes=max_probes,
        known_source_keys=known_keys,
        verified_board_slugs=verified_slugs,
    )
