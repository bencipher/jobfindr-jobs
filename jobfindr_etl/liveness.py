"""Conservative liveness verification, stale marking, and complete-snapshot-gated expiry."""

from __future__ import annotations

import re
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import List, Optional, Set

import httpx

from .adapters.base import BoundedHttpClient, ResponseTooLargeError
from .liveness_dates import deadline_utc
from .schemas import ActiveState, FetchReceipt
from .store.base import CanonicalStore

_CLOSED_MARKERS = (
    "this position has been filled",
    "job is no longer available",
    "no longer accepting applications",
    "this job has expired",
    "this role has been closed",
    "posting not found",
)


@dataclass(frozen=True)
class UrlLivenessResult:
    state: ActiveState
    http_status: Optional[int]
    reason: str


def is_deadline_passed(deadline_raw: Optional[str], now: Optional[datetime] = None) -> bool:
    """Return True ONLY when an explicit ISO date/datetime deadline is unambiguously in the past.

    Date-only strings like '2026-12-15' expire at 23:59:59 UTC on that day (never 24h early).
    """
    deadline = deadline_utc(deadline_raw)
    return deadline is not None and deadline <= (now or datetime.now(timezone.utc))


def apply_snapshot_expiry(
    store: CanonicalStore,
    *,
    run_id: str,
    receipt: FetchReceipt,
    seen_source_listing_ids: Set[str],
    missing_runs_threshold: int,
) -> List[str]:
    """Close absent listings ONLY on a valid, complete, non-empty source snapshot.

    Key safety invariants:
    1. A failed, partial, truncated, throttled, or timed-out fetch MUST NEVER close jobs.
    2. A suspicious 0-job `200 OK` response from a board that previously had active jobs
       MUST NOT trigger mass wipeout (guard against upstream board migrations / empty glitches).
    """
    if receipt.status != "complete" or not receipt.is_complete_snapshot or receipt.truncated:
        return []
    if receipt.fetched_count == 0:
        return []

    return store.apply_complete_snapshot_absence(
        run_id=run_id,
        source_key=receipt.source_key,
        seen_source_listing_ids=seen_source_listing_ids,
        missing_runs_threshold=max(1, missing_runs_threshold),
    )


def check_url_liveness(
    url: str,
    expected_title: str,
    *,
    http: Optional[BoundedHttpClient] = None,
    client: Optional[httpx.Client] = None,
    timeout_seconds: float = 10.0,
) -> UrlLivenessResult:
    """Conservative HTTP liveness verifier.

    - HTTP 404 / 410 -> CLOSED
    - Explicit closed banner in 200 HTML -> CLOSED
    - HTTP 200 with matching title -> OPEN
    - HTTP 200 with empty/JS-shell title -> UNCERTAIN (NEVER closes!)
    - HTTP 401/403/429/5xx/timeout/network error -> VERIFICATION_FAILED (NEVER closes!)
    """
    try:
        if http is not None:
            body, status_code = http.get_text(url, timeout_seconds=timeout_seconds)
        elif client is not None:
            resp = client.get(
                url,
                timeout=timeout_seconds,
                follow_redirects=True,
                headers={"User-Agent": "JobfindrETL/0.2 (+https://jobfindr.ng)"},
            )
            status_code = resp.status_code
            body = resp.text or ""
        else:
            with httpx.Client(follow_redirects=True, timeout=timeout_seconds) as c:
                resp = c.get(url, headers={"User-Agent": "JobfindrETL/0.2 (+https://jobfindr.ng)"})
                status_code = resp.status_code
                body = resp.text or ""
    except (httpx.TimeoutException, httpx.TransportError, ResponseTooLargeError) as exc:
        return UrlLivenessResult(
            state=ActiveState.VERIFICATION_FAILED,
            http_status=None,
            reason=f"transport_error:{type(exc).__name__}",
        )

    if status_code in {404, 410}:
        return UrlLivenessResult(
            state=ActiveState.CLOSED,
            http_status=status_code,
            reason=f"http_{status_code}",
        )

    if status_code in {401, 403, 429} or status_code >= 500:
        return UrlLivenessResult(
            state=ActiveState.VERIFICATION_FAILED,
            http_status=status_code,
            reason=f"non_authoritative_http_{status_code}",
        )

    if status_code != 200:
        return UrlLivenessResult(
            state=ActiveState.UNCERTAIN,
            http_status=status_code,
            reason=f"unexpected_http_{status_code}",
        )

    lowered_body = body.lower()
    for marker in _CLOSED_MARKERS:
        if marker in lowered_body:
            return UrlLivenessResult(
                state=ActiveState.CLOSED,
                http_status=200,
                reason=f"closed_marker:{marker}",
            )

    title_match = re.search(r"<title[^>]*>(.*?)</title>", body, re.IGNORECASE | re.DOTALL)
    page_title = title_match.group(1).strip() if title_match else ""
    if expected_title and expected_title.strip().lower() in page_title.lower():
        return UrlLivenessResult(state=ActiveState.OPEN, http_status=200, reason="title_matched")

    return UrlLivenessResult(
        state=ActiveState.UNCERTAIN,
        http_status=200,
        reason="unverified_page_title",
    )
