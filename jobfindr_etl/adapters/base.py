"""Bounded HTTP client (streaming byte cap + persistent pooling + SSRF guard) and shared adapter helpers."""

from __future__ import annotations

import hashlib
import json
import time
from abc import ABC, abstractmethod
from datetime import datetime, timezone
from typing import Any, Dict, List, Optional, Tuple
from urllib.parse import urljoin, urlparse

import httpx

from ..schemas import FetchReceipt, RawJobEnvelope, SourceConfig


class ResponseTooLargeError(ValueError):
    """Raised when an upstream source response exceeds configured byte limits."""


class InvalidPayloadShapeError(ValueError):
    """Raised when an upstream API returns an unexpected JSON shape."""


class UnsafeRedirectOrUrlError(ValueError):
    """Raised when a pagination or source URL fails scheme/host allowlist validation."""


def validate_same_host_https(url: str, allowed_host_suffix: str) -> str:
    """Prevent SSRF by enforcing HTTPS and expected host suffix on untrusted pagination links."""
    parsed = urlparse(url.strip())
    host = (parsed.hostname or "").lower()
    suffix = allowed_host_suffix.lower().lstrip(".")
    if parsed.scheme.lower() != "https" or not host:
        raise UnsafeRedirectOrUrlError(f"Non-HTTPS or hostless URL rejected: {url!r}")
    if host != suffix and not host.endswith(f".{suffix}"):
        raise UnsafeRedirectOrUrlError(f"Host {host!r} outside allowed suffix {suffix!r}")
    return url.strip()


def parse_iso_dt(value: Any) -> Optional[datetime]:
    """Parse ISO-8601 strings or epoch ms/seconds into timezone-aware UTC datetimes."""
    if not value:
        return None
    if isinstance(value, (int, float)):
        ts = float(value) / 1000.0 if float(value) > 1e12 else float(value)
        return datetime.fromtimestamp(ts, tz=timezone.utc)
    if isinstance(value, str):
        cleaned = value.strip()
        if cleaned.endswith("Z"):
            cleaned = cleaned[:-1] + "+00:00"
        try:
            dt = datetime.fromisoformat(cleaned)
            return dt if dt.tzinfo else dt.replace(tzinfo=timezone.utc)
        except ValueError:
            return None
    return None


def compute_raw_hash(payload: Any) -> str:
    """Deterministic SHA-256 hash of a raw source job payload."""
    serialized = json.dumps(payload, sort_keys=True, ensure_ascii=False, default=str)
    return hashlib.sha256(serialized.encode("utf-8")).hexdigest()


def success_receipt(
    source: SourceConfig,
    records: List[RawJobEnvelope],
    *,
    started: float,
    pages_fetched: int,
    truncated: bool,
    http_status: Optional[int],
    is_complete_snapshot: Optional[bool] = None,
) -> FetchReceipt:
    """DRY builder for complete/partial source fetch receipts."""
    complete = (not truncated) if is_complete_snapshot is None else is_complete_snapshot
    return FetchReceipt(
        source_key=source.source_key,
        source_kind=source.source_kind,
        status="partial" if truncated else "complete",
        is_complete_snapshot=complete,
        records=records,
        fetched_count=len(records),
        pages_fetched=pages_fetched,
        truncated=truncated,
        duration_ms=int((time.monotonic() - started) * 1000),
        http_status=http_status,
    )


def failure_receipt(
    source: SourceConfig,
    exc: Exception,
    *,
    started: float,
    records: List[RawJobEnvelope],
    pages_fetched: int,
) -> FetchReceipt:
    """DRY builder for failed/partial-on-error fetch receipts (never marks snapshot complete)."""
    status_code = None
    if isinstance(exc, httpx.HTTPStatusError) and exc.response is not None:
        status_code = exc.response.status_code
    return FetchReceipt(
        source_key=source.source_key,
        source_kind=source.source_kind,
        status="partial" if records else "failed",
        is_complete_snapshot=False,
        records=records,
        fetched_count=len(records),
        pages_fetched=pages_fetched,
        truncated=bool(records),
        duration_ms=int((time.monotonic() - started) * 1000),
        http_status=status_code,
        error_class=type(exc).__name__,
        error_message=str(exc)[:300],
    )


def require_board_token(source: SourceConfig, adapter_name: str) -> str:
    if not source.board_token or not source.board_token.strip():
        raise ValueError(f"Missing board_token for {adapter_name}")
    return source.board_token.strip()


class BoundedHttpClient:
    """Rate-limited, timeout-bounded, streaming size-capped HTTP client reusing one pool."""

    RETRYABLE_STATUS = frozenset({429, 500, 502, 503, 504})

    def __init__(
        self,
        user_agent: str = "JobfindrETL/0.2 (+https://jobfindr.ng)",
        max_retries: int = 3,
        backoff_base_seconds: float = 1.0,
        client: Optional[httpx.Client] = None,
        sleep_fn=time.sleep,
    ) -> None:
        self.user_agent = user_agent
        self.max_retries = max_retries
        self.backoff_base_seconds = backoff_base_seconds
        self._owns_client = client is None
        self._client = client or httpx.Client(follow_redirects=False)
        self._sleep = sleep_fn
        self._last_request_by_host: Dict[str, float] = {}

    def close(self) -> None:
        if self._owns_client:
            self._client.close()

    def _stream_bytes(
        self,
        url: str,
        *,
        accept: str,
        timeout_seconds: float,
        max_bytes: int,
        min_interval_seconds: float,
        headers: Optional[Dict[str, str]] = None,
        allowed_host_suffix: Optional[str] = None,
        raise_for_status: bool = True,
        max_redirects: int = 5,
    ) -> Tuple[bytes, int, Optional[str]]:
        if allowed_host_suffix:
            validate_same_host_https(url, allowed_host_suffix)
        initial_parsed = urlparse(url)
        if initial_parsed.scheme.lower() not in {"http", "https"} or not initial_parsed.netloc:
            raise UnsafeRedirectOrUrlError(f"Refusing invalid URL: {url!r}")

        initial_origin = (initial_parsed.scheme.lower(), initial_parsed.netloc.lower())
        base_headers = {"User-Agent": self.user_agent, "Accept": accept}
        if headers:
            base_headers.update(headers)

        last_exc: Optional[Exception] = None
        for attempt in range(self.max_retries):
            current_url = url
            current_headers = dict(base_headers)
            try:
                for hop in range(max_redirects + 1):
                    parsed_hop = urlparse(current_url)
                    if parsed_hop.scheme.lower() not in {"http", "https"} or not parsed_hop.netloc:
                        raise UnsafeRedirectOrUrlError(f"Refusing invalid URL: {current_url!r}")
                    if allowed_host_suffix:
                        validate_same_host_https(current_url, allowed_host_suffix)

                    host = parsed_hop.netloc.lower()
                    self._pace(host, min_interval_seconds)

                    with self._client.stream(
                        "GET", current_url, timeout=timeout_seconds, headers=current_headers, follow_redirects=False
                    ) as resp:
                        # Manual bounded redirect loop: validate EVERY hop BEFORE following & strip auth headers cross-origin!
                        if resp.status_code in {301, 302, 303, 307, 308} and resp.headers.get("location"):
                            if hop >= max_redirects:
                                raise UnsafeRedirectOrUrlError(f"Too many redirects (> {max_redirects}) for {host}")
                            next_url = urljoin(current_url, resp.headers["location"].strip())
                            next_parsed = urlparse(next_url)
                            if next_parsed.scheme.lower() not in {"http", "https"} or not next_parsed.netloc:
                                raise UnsafeRedirectOrUrlError(f"Refusing redirect to invalid URL: {next_url!r}")
                            if allowed_host_suffix:
                                validate_same_host_https(next_url, allowed_host_suffix)
                            if (next_parsed.scheme.lower(), next_parsed.netloc.lower()) != initial_origin:
                                current_headers = {
                                    k: v
                                    for k, v in current_headers.items()
                                    if k.lower() not in {"authorization", "cookie", "x-subscription-token", "x-api-key"}
                                }
                            current_url = next_url
                            continue

                        if raise_for_status and resp.status_code in self.RETRYABLE_STATUS:
                            if attempt + 1 < self.max_retries:
                                retry_after = _parse_retry_after(resp.headers.get("Retry-After"))
                                delay = retry_after if retry_after is not None else self.backoff_base_seconds * (2**attempt)
                                self._sleep(min(delay, 30.0))
                                break
                            resp.raise_for_status()

                        if raise_for_status:
                            resp.raise_for_status()

                        chunks: List[bytes] = []
                        total = 0
                        for chunk in resp.iter_bytes():
                            total += len(chunk)
                            if total > max_bytes:
                                raise ResponseTooLargeError(
                                    f"Response from {host} exceeded {max_bytes} bytes"
                                )
                            chunks.append(chunk)

                        return b"".join(chunks), resp.status_code, resp.headers.get("etag")
            except (httpx.TimeoutException, httpx.TransportError) as exc:
                last_exc = exc
                if attempt + 1 < self.max_retries:
                    self._sleep(min(self.backoff_base_seconds * (2**attempt), 15.0))
                    continue
                raise

        if last_exc:
            raise last_exc
        raise RuntimeError("Unreachable retry termination")

    def get_json(
        self,
        url: str,
        *,
        timeout_seconds: float = 15.0,
        max_bytes: int = 5 * 1024 * 1024,
        min_interval_seconds: float = 0.5,
        headers: Optional[Dict[str, str]] = None,
        allowed_host_suffix: Optional[str] = None,
    ) -> Tuple[Any, int, Optional[str]]:
        """Fetch JSON with streaming byte cap, host pacing, and bounded retries."""
        raw_bytes, status_code, etag = self._stream_bytes(
            url,
            accept="application/json",
            timeout_seconds=timeout_seconds,
            max_bytes=max_bytes,
            min_interval_seconds=min_interval_seconds,
            headers=headers,
            allowed_host_suffix=allowed_host_suffix,
            raise_for_status=True,
        )
        host = (urlparse(url).netloc or "").lower()
        try:
            data = json.loads(raw_bytes.decode("utf-8"))
        except (ValueError, UnicodeDecodeError) as exc:
            raise InvalidPayloadShapeError(f"Non-JSON response from {host}") from exc
        return data, status_code, etag

    def get_bytes(
        self,
        url: str,
        *,
        timeout_seconds: float = 10.0,
        max_bytes: int = 3 * 1024 * 1024,
        min_interval_seconds: float = 0.5,
        allowed_host_suffix: Optional[str] = None,
    ) -> Tuple[bytes, int]:
        """Fetch bounded raw bytes (e.g. .xml.gz sitemaps) with pacing, SSRF guard, and size cap."""
        raw_bytes, status_code, _ = self._stream_bytes(
            url,
            accept="application/xml,text/xml,application/gzip,*/*;q=0.8",
            timeout_seconds=timeout_seconds,
            max_bytes=max_bytes,
            min_interval_seconds=min_interval_seconds,
            allowed_host_suffix=allowed_host_suffix,
            raise_for_status=False,
        )
        return raw_bytes, status_code

    def get_text(
        self,
        url: str,
        *,
        timeout_seconds: float = 10.0,
        max_bytes: int = 1 * 1024 * 1024,
        min_interval_seconds: float = 0.5,
        allowed_host_suffix: Optional[str] = None,
    ) -> Tuple[str, int]:
        """Fetch bounded HTML/text with pacing and User-Agent without raising on HTTP status."""
        raw_bytes, status_code, _ = self._stream_bytes(
            url,
            accept="text/html,application/xhtml+xml,text/plain;q=0.9,*/*;q=0.8",
            timeout_seconds=timeout_seconds,
            max_bytes=max_bytes,
            min_interval_seconds=min_interval_seconds,
            allowed_host_suffix=allowed_host_suffix,
            raise_for_status=False,
        )
        return raw_bytes.decode("utf-8", errors="replace"), status_code

    def _pace(self, host: str, min_interval: float) -> None:
        if min_interval <= 0:
            return
        now = time.monotonic()
        last = self._last_request_by_host.get(host)
        if last is not None:
            elapsed = now - last
            if elapsed < min_interval:
                self._sleep(min_interval - elapsed)
        self._last_request_by_host[host] = time.monotonic()


def _parse_retry_after(value: Optional[str]) -> Optional[float]:
    if not value:
        return None
    try:
        return max(0.0, float(value.strip()))
    except ValueError:
        return None


class SourceAdapter(ABC):
    """Replaceable source adapter contract."""

    adapter_name: str

    @abstractmethod
    def fetch(self, source: SourceConfig, http: BoundedHttpClient, max_jobs: int = 500) -> FetchReceipt:
        """Fetch bounded postings and return an explicit completeness receipt."""

    def enrich_envelope(
        self,
        envelope: RawJobEnvelope,
        source: SourceConfig,
        http: BoundedHttpClient,
    ) -> RawJobEnvelope:
        """Optional lazy detail fetch invoked ONLY for new or changed postings after incremental gating."""
        return envelope

    def fetch_board_company_info(
        self,
        source: SourceConfig,
        http: BoundedHttpClient,
    ) -> Tuple[Optional[str], Optional[str]]:
        """Optional lightweight board-level `(company_name, company_description_html)` lookup when uncached in DB."""
        return None, None
