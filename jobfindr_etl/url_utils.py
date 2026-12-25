"""Canonical URL normalization, host safety checks, and company domain extraction."""

from __future__ import annotations

import re
from typing import Optional
from urllib.parse import parse_qsl, urlencode, urlparse, urlunparse

_TRACKING_PARAMS = {
    "utm_source",
    "utm_medium",
    "utm_campaign",
    "utm_term",
    "utm_content",
    "utm_id",
    "ref",
    "referrer",
    "source",
    "gh_src",
    "lever-source",
    "lever-origin",
    "fbclid",
    "gclid",
    "mc_cid",
    "mc_eid",
    "trk",
}

_NON_COMPANY_HOST_SUFFIXES = (
    "greenhouse.io",
    "lever.co",
    "ashbyhq.com",
    "workable.com",
    "smartrecruiters.com",
    "breezy.hr",
    "bamboohr.com",
    "workday.com",
    "myworkdayjobs.com",
    "icims.com",
    "jobvite.com",
    "recruitee.com",
    "personio.de",
    "personio.com",
    "remotive.com",
    "jobicy.com",
    "himalayas.app",
    "arbeitnow.com",
    "linkedin.com",
    "twitter.com",
    "x.com",
    "github.com",
    "gitlab.com",
    "youtube.com",
    "youtu.be",
    "vimeo.com",
    "facebook.com",
    "instagram.com",
    "tiktok.com",
    "discord.gg",
    "discord.com",
    "slack.com",
    "medium.com",
    "substack.com",
    "google.com",
    "forms.gle",
    "goo.gl",
    "bit.ly",
    "tinyurl.com",
    "t.co",
    "notion.so",
    "notion.site",
    "coda.io",
    "airtable.com",
    "calendly.com",
    "zoom.us",
    "loom.com",
    "figma.com",
    "wikipedia.org",
    "ycombinator.com",
    "techcrunch.com",
    "crunchbase.com",
    "glassdoor.com",
    "indeed.com",
    "gmail.com",
    "outlook.com",
    "hotmail.com",
    "yahoo.com",
    "proton.me",
    "protonmail.com",
    "icloud.com",
    "schema.org",
    "w3.org",
)


def is_non_company_domain(host: str) -> bool:
    """Return True if `host` belongs to a known ATS, social network, URL shortener, or generic provider."""
    low = host.lower().strip(".")
    return any(low == suffix or low.endswith(f".{suffix}") for suffix in _NON_COMPANY_HOST_SUFFIXES)


def canonicalize_url(raw_url: str) -> str:
    """Normalize HTTP/HTTPS URLs and strip tracking query parameters."""
    cleaned = raw_url.strip()
    parsed = urlparse(cleaned)
    if parsed.scheme.lower() not in {"http", "https"} or not parsed.netloc:
        raise ValueError(f"Unsupported or invalid job URL scheme/host: {raw_url!r}")

    scheme = parsed.scheme.lower()
    host = parsed.netloc.lower()
    if host.endswith(":80") and scheme == "http":
        host = host[:-3]
    elif host.endswith(":443") and scheme == "https":
        host = host[:-4]

    path = re.sub(r"/{2,}", "/", parsed.path or "/")
    if path != "/" and path.endswith("/"):
        path = path[:-1]

    filtered_query = [
        (k, v)
        for k, v in parse_qsl(parsed.query, keep_blank_values=False)
        if k.lower() not in _TRACKING_PARAMS and not k.lower().startswith("utm_")
    ]
    filtered_query.sort()
    query = urlencode(filtered_query)

    return urlunparse((scheme, host, path, "", query, ""))


def normalize_company_domain(website_url: Optional[str]) -> Optional[str]:
    """Extract normalized root/host domain for a company website, ignoring ATS hosts."""
    if not website_url:
        return None
    raw = website_url.strip()
    if not raw:
        return None
    if "://" not in raw:
        raw = f"https://{raw}"
    try:
        parsed = urlparse(raw)
    except ValueError:
        return None
    host = (parsed.hostname or "").lower().strip(".")
    if not host or "." not in host:
        return None
    if host.startswith("www."):
        host = host[4:]
    if is_non_company_domain(host):
        return None
    return host


def normalize_company_name(name: str) -> str:
    """Produce a deterministic comparison key for a company name."""
    cleaned = name.lower().strip()
    cleaned = re.sub(r"\b(inc|llc|ltd|limited|corp|corporation|gmbh|plc|co)\.?\b", "", cleaned)
    cleaned = re.sub(r"[^a-z0-9]+", " ", cleaned)
    return re.sub(r"\s+", " ", cleaned).strip()


_TWO_PART_TLDS = frozenset({"co.uk", "org.uk", "ac.uk", "com.au", "com.ng", "org.ng", "co.za", "com.br", "co.in", "co.jp", "com.sg"})


def extract_registrable_domain_label(domain: str) -> str:
    """Return the registrable second-level domain label (e.g. 'datadoghq' from 'app.datadoghq.com', 'acme' from 'jobs.acme.co.uk')."""
    parts = [p for p in domain.lower().strip(".").split(".") if p]
    if len(parts) < 2:
        return ""
    last_two = f"{parts[-2]}.{parts[-1]}"
    if last_two in _TWO_PART_TLDS and len(parts) >= 3:
        return parts[-3]
    return parts[-2]


def registrable_domain(domain: str) -> str:
    """Return the registrable root domain (e.g. 'datadoghq.com' from 'careers.datadoghq.com', 'acme.co.uk' from 'jobs.acme.co.uk')."""
    parts = [p for p in domain.lower().strip(".").split(".") if p]
    if len(parts) < 2:
        return domain.lower().strip(".")
    if f"{parts[-2]}.{parts[-1]}" in _TWO_PART_TLDS and len(parts) >= 3:
        return ".".join(parts[-3:])
    return ".".join(parts[-2:])


def is_slug_derived_name(name: Optional[str], slug_or_source_key: Optional[str] = None) -> bool:
    """Return True if `name` is missing, all-lowercase, or merely a humanized slug placeholder ('Odinlabs', 'Gitlab Org')."""
    if not name or not name.strip():
        return True
    stripped = name.strip()
    if not any(ch.isupper() for ch in stripped):
        return True
    if slug_or_source_key:
        raw_slug = slug_or_source_key.split(":", 1)[1] if ":" in slug_or_source_key else slug_or_source_key
        slug_alnum = re.sub(r"[^a-z0-9]", "", raw_slug.lower())
        name_alnum = re.sub(r"[^a-z0-9]", "", stripped.lower())
        if slug_alnum and name_alnum == slug_alnum:
            # Treat Title-Cased slug ("Odinlabs", "Gitlab Org") as replaceable by an authoritative ATS API name ("ODIN Labs", "GitLab")
            parts = [p for p in re.split(r"[-_\s]+", raw_slug.strip()) if p]
            humanized = " ".join(p.capitalize() for p in parts)
            if stripped == humanized:
                return True
    return False
