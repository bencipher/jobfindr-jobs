"""Optional remote feed adapters (Remotive, Jobicy, Himalayas, Arbeitnow).

Not enabled by default in Jobfindr's direct-ATS discovery pipeline because public aggregator
JSON feeds return intermediary wrapper URLs rather than direct employer ATS application links.
When explicitly invoked, all records are tagged `is_aggregator=True` and `verified_on_ats=False`.
"""

from __future__ import annotations

import time
from typing import Any, List, Optional

from ..schemas import FetchReceipt, RawJobEnvelope, SourceConfig
from .base import (
    BoundedHttpClient,
    InvalidPayloadShapeError,
    SourceAdapter,
    compute_raw_hash,
    failure_receipt,
    parse_iso_dt,
    success_receipt,
    validate_same_host_https,
)


def _to_float(val: Any) -> Optional[float]:
    if val is None or val == "":
        return None
    try:
        return float(val)
    except (ValueError, TypeError):
        return None


class RemotiveAdapter(SourceAdapter):
    adapter_name = "remotive"

    def fetch(self, source: SourceConfig, http: BoundedHttpClient, max_jobs: int = 500) -> FetchReceipt:
        started = time.monotonic()
        records: List[RawJobEnvelope] = []
        url = source.feed_url or "https://remotive.com/api/remote-jobs"
        try:
            data, status_code, etag = http.get_json(
                url,
                timeout_seconds=source.timeout_seconds,
                max_bytes=source.max_response_bytes,
                min_interval_seconds=source.min_request_interval_seconds,
            )
            if not isinstance(data, dict) or not isinstance(data.get("jobs"), list):
                raise InvalidPayloadShapeError("Remotive response missing 'jobs' list")

            jobs = data["jobs"]
            truncated = len(jobs) > max_jobs
            for item in jobs[:max_jobs]:
                if not isinstance(item, dict):
                    continue
                job_url = str(item.get("url") or "").strip()
                title = str(item.get("title") or "").strip()
                company = str(item.get("company_name") or "").strip()
                if not job_url or not title or not company:
                    continue
                records.append(
                    RawJobEnvelope(
                        source_key=source.source_key,
                        adapter=self.adapter_name,
                        source_record_id=str(item.get("id")) if item.get("id") is not None else None,
                        company_raw=company,
                        title_raw=title,
                        location_raw=item.get("candidate_required_location") or None,
                        work_mode_hint="remote",
                        description_html=item.get("description") or "",
                        posting_url=job_url,
                        application_url=job_url,
                        source_category=item.get("category"),
                        commitment_raw=item.get("job_type"),
                        salary_raw=item.get("salary") or None,
                        tags_raw=[str(t) for t in (item.get("tags") or []) if t],
                        posted_at=parse_iso_dt(item.get("publication_date")),
                        etag=etag,
                        raw_hash=compute_raw_hash(item),
                        is_aggregator=True,
                        verified_on_ats=False,
                        source_evidence=["feed:remotive"],
                        raw_payload=item,
                    )
                )
            # Remotive is a rolling aggregator feed, never a complete employer-board snapshot
            return success_receipt(
                source,
                records,
                started=started,
                pages_fetched=1,
                truncated=truncated,
                http_status=status_code,
                is_complete_snapshot=False,
            )
        except Exception as exc:
            return failure_receipt(source, exc, started=started, records=records, pages_fetched=1)


class JobicyAdapter(SourceAdapter):
    adapter_name = "jobicy"

    def fetch(self, source: SourceConfig, http: BoundedHttpClient, max_jobs: int = 500) -> FetchReceipt:
        started = time.monotonic()
        records: List[RawJobEnvelope] = []
        url = source.feed_url or "https://jobicy.com/api/v2/remote-jobs?count=50"
        try:
            data, status_code, etag = http.get_json(
                url,
                timeout_seconds=source.timeout_seconds,
                max_bytes=source.max_response_bytes,
                min_interval_seconds=source.min_request_interval_seconds,
            )
            if not isinstance(data, dict) or not isinstance(data.get("jobs"), list):
                raise InvalidPayloadShapeError("Jobicy response missing 'jobs' list")

            jobs = data["jobs"]
            truncated = len(jobs) > max_jobs
            for item in jobs[:max_jobs]:
                if not isinstance(item, dict):
                    continue
                job_url = str(item.get("url") or "").strip()
                title = str(item.get("jobTitle") or "").strip()
                company = str(item.get("companyName") or "").strip()
                if not job_url or not title or not company:
                    continue
                industries = item.get("jobIndustry") or []
                job_types = item.get("jobType") or []
                sal_min = _to_float(item.get("annualSalaryMin"))
                sal_max = _to_float(item.get("annualSalaryMax"))
                full_html = item.get("jobDescription") or ""
                records.append(
                    RawJobEnvelope(
                        source_key=source.source_key,
                        adapter=self.adapter_name,
                        source_record_id=str(item.get("id")) if item.get("id") is not None else None,
                        company_raw=company,
                        title_raw=title,
                        location_raw=item.get("jobGeo") or None,
                        work_mode_hint="remote",
                        description_html=full_html,
                        # Only fall back to short excerpt when full HTML description is absent
                        description_raw="" if full_html else (item.get("jobExcerpt") or ""),
                        posting_url=job_url,
                        application_url=job_url,
                        source_category=str(industries[0]) if industries else None,
                        commitment_raw=str(job_types[0]) if job_types else None,
                        experience_raw=item.get("jobLevel"),
                        salary_min=sal_min,
                        salary_max=sal_max,
                        salary_currency=item.get("salaryCurrency"),
                        salary_period="year" if (sal_min or sal_max) else None,
                        posted_at=parse_iso_dt(item.get("pubDate")),
                        etag=etag,
                        raw_hash=compute_raw_hash(item),
                        is_aggregator=True,
                        verified_on_ats=False,
                        source_evidence=["feed:jobicy"],
                        raw_payload=item,
                    )
                )
            # Jobicy `?count=50` is a rolling top-N window, NEVER a complete snapshot for absence-based closure!
            return success_receipt(
                source,
                records,
                started=started,
                pages_fetched=1,
                truncated=truncated,
                http_status=status_code,
                is_complete_snapshot=False,
            )
        except Exception as exc:
            return failure_receipt(source, exc, started=started, records=records, pages_fetched=1)


class HimalayasAdapter(SourceAdapter):
    adapter_name = "himalayas"

    def fetch(self, source: SourceConfig, http: BoundedHttpClient, max_jobs: int = 500) -> FetchReceipt:
        started = time.monotonic()
        records: List[RawJobEnvelope] = []
        base_url = source.feed_url or "https://himalayas.app/jobs/api?limit=50"
        pages = 0
        offset = 0
        truncated = False
        last_status: Optional[int] = None
        total_count: Optional[int] = None

        try:
            while pages < source.max_pages:
                sep = "&" if "?" in base_url else "?"
                url = f"{base_url}{sep}offset={offset}"
                data, last_status, etag = http.get_json(
                    url,
                    timeout_seconds=source.timeout_seconds,
                    max_bytes=source.max_response_bytes,
                    min_interval_seconds=source.min_request_interval_seconds,
                )
                pages += 1
                if not isinstance(data, dict) or not isinstance(data.get("jobs"), list):
                    raise InvalidPayloadShapeError("Himalayas response missing 'jobs' list")

                jobs = data["jobs"]
                if isinstance(data.get("totalCount"), int):
                    total_count = int(data["totalCount"])
                api_page_limit = int(data.get("limit") or 20)
                if not jobs:
                    break
                for item in jobs:
                    if len(records) >= max_jobs:
                        truncated = True
                        break
                    if not isinstance(item, dict):
                        continue
                    job_url = str(item.get("guid") or item.get("applicationLink") or "").strip()
                    apply_url = str(item.get("applicationLink") or job_url).strip()
                    title = str(item.get("title") or "").strip()
                    company = str(item.get("companyName") or "").strip()
                    if not job_url or not title or not company:
                        continue
                    # NEVER fabricate "Worldwide" when locationRestrictions is empty!
                    locs = [str(x).strip() for x in (item.get("locationRestrictions") or []) if str(x).strip()]
                    loc_str = ", ".join(locs) if locs else None
                    cats = item.get("categories") or []
                    sen = item.get("seniority") or []
                    full_html = item.get("description") or ""
                    records.append(
                        RawJobEnvelope(
                            source_key=source.source_key,
                            adapter=self.adapter_name,
                            source_record_id=str(item.get("guid")) if item.get("guid") else None,
                            company_raw=company,
                            title_raw=title,
                            location_raw=loc_str,
                            work_mode_hint="remote",
                            description_html=full_html,
                            description_raw="" if full_html else (item.get("excerpt") or ""),
                            posting_url=job_url,
                            application_url=apply_url,
                            source_category=str(cats[0]) if cats else None,
                            tags_raw=[str(c) for c in cats if c],
                            experience_raw=str(sen[0]) if sen else None,
                            commitment_raw=item.get("employmentType"),
                            salary_min=_to_float(item.get("minSalary")),
                            salary_max=_to_float(item.get("maxSalary")),
                            salary_currency=item.get("currency"),
                            salary_period="year" if (item.get("minSalary") or item.get("maxSalary")) else None,
                            posted_at=parse_iso_dt(item.get("pubDate")),
                            etag=etag,
                            raw_hash=compute_raw_hash(item),
                            is_aggregator=True,
                            verified_on_ats=False,
                            source_evidence=["feed:himalayas"],
                            raw_payload=item,
                        )
                    )

                offset += len(jobs)
                if total_count is not None and offset >= total_count:
                    break
                if total_count is None and len(jobs) < api_page_limit:
                    break
                if len(records) >= max_jobs or pages >= source.max_pages:
                    truncated = True
                    break

            # Rolling/capped aggregator feeds cannot assert complete-board absence unless full totalCount was exhausted
            is_complete = (not truncated) and (total_count is not None and offset >= total_count)
            return success_receipt(
                source,
                records,
                started=started,
                pages_fetched=pages,
                truncated=truncated,
                http_status=last_status,
                is_complete_snapshot=is_complete,
            )
        except Exception as exc:
            return failure_receipt(source, exc, started=started, records=records, pages_fetched=pages)


class ArbeitnowAdapter(SourceAdapter):
    adapter_name = "arbeitnow"

    def fetch(self, source: SourceConfig, http: BoundedHttpClient, max_jobs: int = 500) -> FetchReceipt:
        started = time.monotonic()
        records: List[RawJobEnvelope] = []
        base_url = source.feed_url or "https://www.arbeitnow.com/api/job-board-api"
        pages = 0
        truncated = False
        last_status: Optional[int] = None

        try:
            next_url: Optional[str] = base_url
            while next_url and pages < source.max_pages:
                # Guard against SSRF via untrusted links.next
                safe_url = validate_same_host_https(next_url, "arbeitnow.com")
                data, last_status, etag = http.get_json(
                    safe_url,
                    timeout_seconds=source.timeout_seconds,
                    max_bytes=source.max_response_bytes,
                    min_interval_seconds=source.min_request_interval_seconds,
                    allowed_host_suffix="arbeitnow.com",
                )
                pages += 1
                if not isinstance(data, dict) or not isinstance(data.get("data"), list):
                    raise InvalidPayloadShapeError("Arbeitnow response missing 'data' list")

                items = data["data"]
                if not items:
                    break
                for item in items:
                    if len(records) >= max_jobs:
                        truncated = True
                        break
                    if not isinstance(item, dict):
                        continue
                    job_url = str(item.get("url") or "").strip()
                    title = str(item.get("title") or "").strip()
                    company = str(item.get("company_name") or "").strip()
                    if not job_url or not title or not company:
                        continue
                    loc = item.get("location") or ""
                    if item.get("remote") and "remote" not in str(loc).lower():
                        loc = f"Remote - {loc}".strip(" -")
                    records.append(
                        RawJobEnvelope(
                            source_key=source.source_key,
                            adapter=self.adapter_name,
                            source_record_id=str(item.get("slug")) if item.get("slug") else None,
                            company_raw=company,
                            title_raw=title,
                            location_raw=loc or None,
                            work_mode_hint="remote" if item.get("remote") else None,
                            description_html=item.get("description") or "",
                            posting_url=job_url,
                            application_url=job_url,
                            tags_raw=[str(t) for t in (item.get("tags") or []) if t],
                            commitment_raw=", ".join(item.get("job_types") or []) or None,
                            posted_at=parse_iso_dt(item.get("created_at")),
                            etag=etag,
                            raw_hash=compute_raw_hash(item),
                            is_aggregator=True,
                            verified_on_ats=False,
                            source_evidence=["feed:arbeitnow"],
                            raw_payload=item,
                        )
                    )
                links = data.get("links") or {}
                next_url = links.get("next") if isinstance(links, dict) else None
                if not next_url:
                    break
                if len(records) >= max_jobs or pages >= source.max_pages:
                    truncated = True
                    break

            return success_receipt(source, records, started=started, pages_fetched=pages, truncated=truncated, http_status=last_status)
        except Exception as exc:
            return failure_receipt(source, exc, started=started, records=records, pages_fetched=pages)
