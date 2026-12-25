"""Direct ATS API adapters: Greenhouse, Lever, Ashby, Workable, SmartRecruiters."""

from __future__ import annotations

import time
from typing import Any, List, Optional
from urllib.parse import quote, unquote

from ..schemas import FetchReceipt, RawJobEnvelope, SourceConfig
from ..url_utils import is_slug_derived_name
from .base import (
    BoundedHttpClient,
    InvalidPayloadShapeError,
    SourceAdapter,
    compute_raw_hash,
    failure_receipt,
    parse_iso_dt,
    require_board_token,
    success_receipt,
    validate_same_host_https,
)


class GreenhouseAdapter(SourceAdapter):
    adapter_name = "greenhouse"

    def fetch(self, source: SourceConfig, http: BoundedHttpClient, max_jobs: int = 500) -> FetchReceipt:
        started = time.monotonic()
        records: List[RawJobEnvelope] = []
        try:
            token = unquote(require_board_token(source, self.adapter_name)).strip()
            enc_token = quote(token, safe="")
            url = f"https://boards-api.greenhouse.io/v1/boards/{enc_token}/jobs?content=true"
            data, status_code, etag = http.get_json(
                url,
                timeout_seconds=source.timeout_seconds,
                max_bytes=source.max_response_bytes,
                min_interval_seconds=source.min_request_interval_seconds,
            )
            if not isinstance(data, dict) or not isinstance(data.get("jobs"), list):
                raise InvalidPayloadShapeError("Greenhouse response missing 'jobs' list")

            jobs = data["jobs"]
            truncated = len(jobs) > max_jobs
            for item in jobs[:max_jobs]:
                if not isinstance(item, dict):
                    continue
                abs_url = str(item.get("absolute_url") or "").strip()
                title = str(item.get("title") or "").strip()
                if not abs_url or not title:
                    continue
                loc_obj = item.get("location") or {}
                loc_name = loc_obj.get("name") if isinstance(loc_obj, dict) else None
                depts = [d.get("name") for d in (item.get("departments") or []) if isinstance(d, dict) and d.get("name")]
                item_company = str(item.get("company_name") or "").strip() or None
                src_company = source.company_name
                # Prefer Greenhouse's official cased company_name over a raw or humanized board slug ("Odinlabs", "Gitlab Org")
                if item_company and is_slug_derived_name(src_company, token):
                    resolved_company = item_company
                else:
                    resolved_company = src_company or item_company or token
                deadline_raw = str(item.get("application_deadline") or "").strip() or None
                records.append(
                    RawJobEnvelope(
                        source_key=source.source_key,
                        adapter=self.adapter_name,
                        source_record_id=str(item.get("id") or "").strip() or None,
                        company_raw=resolved_company,
                        company_external_id=f"greenhouse:{token.lower()}",
                        company_website_raw=source.company_website,
                        title_raw=title,
                        location_raw=loc_name,
                        description_html=item.get("content") or "",
                        posting_url=abs_url,
                        application_url=abs_url,
                        department_raw=", ".join(depts) if depts else None,
                        source_category=depts[0] if depts else None,
                        application_deadline_raw=deadline_raw,
                        updated_at=parse_iso_dt(item.get("updated_at")),
                        posted_at=parse_iso_dt(item.get("first_published")),
                        etag=etag,
                        raw_hash=compute_raw_hash(item),
                        is_aggregator=False,
                        verified_on_ats=True,
                        source_evidence=[f"greenhouse_board:{token}"],
                        raw_payload=item,
                    )
                )
            return success_receipt(source, records, started=started, pages_fetched=1, truncated=truncated, http_status=status_code)
        except Exception as exc:
            return failure_receipt(source, exc, started=started, records=records, pages_fetched=1)

    def fetch_board_company_info(
        self,
        source: SourceConfig,
        http: BoundedHttpClient,
    ) -> tuple[Optional[str], Optional[str]]:
        """Fetch Greenhouse board root (`/v1/boards/{token}`) once when company profile is not yet cached in DB."""
        try:
            token = unquote(require_board_token(source, self.adapter_name)).strip()
            enc_token = quote(token, safe="")
            data, status, _ = http.get_json(
                f"https://boards-api.greenhouse.io/v1/boards/{enc_token}",
                timeout_seconds=min(source.timeout_seconds, 10.0),
                max_bytes=512 * 1024,
                min_interval_seconds=source.min_request_interval_seconds,
                allowed_host_suffix="boards-api.greenhouse.io",
            )
            if status == 200 and isinstance(data, dict):
                name = str(data.get("name") or "").strip() or None
                bio_html = str(data.get("content") or "").strip() or None
                return name, bio_html
        except Exception:
            pass
        return None, None


class LeverAdapter(SourceAdapter):
    adapter_name = "lever"

    def fetch(self, source: SourceConfig, http: BoundedHttpClient, max_jobs: int = 500) -> FetchReceipt:
        started = time.monotonic()
        records: List[RawJobEnvelope] = []
        pages = 0
        last_status: Optional[int] = None
        try:
            token = unquote(require_board_token(source, self.adapter_name)).strip()
            enc_token = quote(token, safe="")
            base_api = (
                validate_same_host_https(source.feed_url.rstrip("/"), "lever.co")
                if source.feed_url
                else f"https://api.lever.co/v0/postings/{enc_token}"
            )
            page_size = min(100, max_jobs)
            skip = 0
            truncated = False

            while pages < source.max_pages:
                url = f"{base_api}?mode=json&limit={page_size}&skip={skip}"
                data, last_status, etag = http.get_json(
                    url,
                    timeout_seconds=source.timeout_seconds,
                    max_bytes=source.max_response_bytes,
                    min_interval_seconds=source.min_request_interval_seconds,
                )
                pages += 1
                if not isinstance(data, list):
                    raise InvalidPayloadShapeError("Lever response is not a list")
                if not data:
                    break

                for item in data:
                    if len(records) >= max_jobs:
                        truncated = True
                        break
                    if not isinstance(item, dict):
                        continue
                    hosted = str(item.get("hostedUrl") or "").strip()
                    title = str(item.get("text") or "").strip()
                    if not hosted or not title:
                        continue
                    cats = item.get("categories") if isinstance(item.get("categories"), dict) else {}
                    dept = cats.get("department")
                    team = cats.get("team")
                    all_locs = [
                        str(x).strip()
                        for x in (cats.get("allLocations") or [])
                        if isinstance(x, str) and str(x).strip()
                    ]
                    loc_str = "; ".join(all_locs) if all_locs else cats.get("location")

                    opening_html = str(item.get("opening") or "").strip()
                    body_html = str(item.get("descriptionBody") or item.get("description") or "").strip()
                    lists_html = "\n".join(
                        f"<h3>{l.get('text') or ''}</h3>{l.get('content') or ''}"
                        for l in (item.get("lists") or [])
                        if isinstance(l, dict)
                    ).strip()
                    additional_html = str(item.get("additional") or "").strip()
                    desc_html = "\n".join(p for p in (opening_html, body_html, lists_html, additional_html) if p)

                    plain_parts = [
                        str(item.get("openingPlain") or "").strip(),
                        str(item.get("descriptionBodyPlain") or item.get("descriptionPlain") or "").strip(),
                        str(item.get("additionalPlain") or "").strip(),
                    ]
                    desc_plain = "\n\n".join(p for p in plain_parts if p)

                    records.append(
                        RawJobEnvelope(
                            source_key=source.source_key,
                            adapter=self.adapter_name,
                            source_record_id=str(item.get("id") or "").strip() or None,
                            company_raw=source.company_name or token,
                            company_external_id=f"lever:{token.lower()}",
                            company_website_raw=source.company_website,
                            title_raw=title,
                            location_raw=loc_str,
                            work_mode_hint=item.get("workplaceType"),
                            description_html=desc_html,
                            description_raw=desc_plain,
                            posting_url=hosted,
                            application_url=str(item.get("applyUrl") or hosted).strip(),
                            department_raw=dept or team,
                            source_category=dept or team,
                            commitment_raw=cats.get("commitment") if isinstance(cats, dict) else None,
                            posted_at=parse_iso_dt(item.get("createdAt")),
                            etag=etag,
                            raw_hash=compute_raw_hash(item),
                            is_aggregator=False,
                            verified_on_ats=True,
                            source_evidence=[f"lever_board:{token}"],
                            raw_payload=item,
                        )
                    )

                if len(data) < page_size:
                    break
                # Full page returned: if we hit max_jobs or max_pages, more records may remain upstream!
                if len(records) >= max_jobs or pages >= source.max_pages:
                    truncated = True
                    break
                skip += page_size

            return success_receipt(source, records, started=started, pages_fetched=pages, truncated=truncated, http_status=last_status)
        except Exception as exc:
            return failure_receipt(source, exc, started=started, records=records, pages_fetched=pages)


class AshbyAdapter(SourceAdapter):
    adapter_name = "ashby"

    def fetch(self, source: SourceConfig, http: BoundedHttpClient, max_jobs: int = 500) -> FetchReceipt:
        started = time.monotonic()
        records: List[RawJobEnvelope] = []
        try:
            token = unquote(require_board_token(source, self.adapter_name)).strip()
            enc_token = quote(token, safe="")
            url = f"https://api.ashbyhq.com/posting-api/job-board/{enc_token}?includeCompensation=true"
            data, status_code, etag = http.get_json(
                url,
                timeout_seconds=source.timeout_seconds,
                max_bytes=source.max_response_bytes,
                min_interval_seconds=source.min_request_interval_seconds,
            )
            if not isinstance(data, dict) or not isinstance(data.get("jobs"), list):
                raise InvalidPayloadShapeError("Ashby response missing 'jobs' list")

            jobs = data["jobs"]
            truncated = len(jobs) > max_jobs
            for item in jobs[:max_jobs]:
                if not isinstance(item, dict):
                    continue
                job_url = str(item.get("jobUrl") or "").strip()
                title = str(item.get("title") or "").strip()
                if not job_url or not title:
                    continue
                work_mode_hint = "remote" if item.get("isRemote") else item.get("workplaceType")
                comp = item.get("compensation") if isinstance(item.get("compensation"), dict) else {}
                salary_summary = (
                    comp.get("compensationTierSummary")
                    or comp.get("scrapeableCompensationSalarySummary")
                )
                loc_parts: List[str] = []
                primary_loc = str(item.get("location") or "").strip()
                if primary_loc:
                    loc_parts.append(primary_loc)
                for sec in (item.get("secondaryLocations") or []):
                    sec_loc = str(sec.get("location") or "").strip() if isinstance(sec, dict) else ""
                    if sec_loc and sec_loc not in loc_parts:
                        loc_parts.append(sec_loc)

                records.append(
                    RawJobEnvelope(
                        source_key=source.source_key,
                        adapter=self.adapter_name,
                        source_record_id=str(item.get("id") or "").strip() or None,
                        company_raw=source.company_name or token,
                        company_external_id=f"ashby:{token.lower()}",
                        company_website_raw=source.company_website,
                        title_raw=title,
                        location_raw="; ".join(loc_parts) if loc_parts else None,
                        work_mode_hint=str(work_mode_hint) if work_mode_hint else None,
                        description_html=item.get("descriptionHtml") or "",
                        description_raw=item.get("descriptionPlain") or "",
                        posting_url=job_url,
                        application_url=str(item.get("applyUrl") or job_url).strip(),
                        department_raw=item.get("department"),
                        source_category=item.get("department") or item.get("team"),
                        employment_type_raw=item.get("employmentType"),
                        salary_raw=str(salary_summary).strip() if salary_summary else None,
                        posted_at=parse_iso_dt(item.get("publishedAt")),
                        etag=etag,
                        raw_hash=compute_raw_hash(item),
                        is_aggregator=False,
                        verified_on_ats=True,
                        source_evidence=[f"ashby_board:{token}"],
                        raw_payload=item,
                    )
                )
            return success_receipt(source, records, started=started, pages_fetched=1, truncated=truncated, http_status=status_code)
        except Exception as exc:
            return failure_receipt(source, exc, started=started, records=records, pages_fetched=1)


class WorkableAdapter(SourceAdapter):
    adapter_name = "workable"

    def fetch(self, source: SourceConfig, http: BoundedHttpClient, max_jobs: int = 500) -> FetchReceipt:
        started = time.monotonic()
        records: List[RawJobEnvelope] = []
        try:
            token = unquote(require_board_token(source, self.adapter_name)).strip()
            enc_token = quote(token, safe="")
            url = f"https://apply.workable.com/api/v1/widget/accounts/{enc_token}?details=true"
            data, status_code, etag = http.get_json(
                url,
                timeout_seconds=source.timeout_seconds,
                max_bytes=source.max_response_bytes,
                min_interval_seconds=source.min_request_interval_seconds,
            )
            if not isinstance(data, dict) or not isinstance(data.get("jobs"), list):
                raise InvalidPayloadShapeError("Workable response missing 'jobs' list")

            jobs = data["jobs"]
            truncated = len(jobs) > max_jobs
            for item in jobs[:max_jobs]:
                if not isinstance(item, dict):
                    continue
                job_url = str(item.get("url") or "").strip()
                title = str(item.get("title") or "").strip()
                if not job_url or not title:
                    continue
                loc_obj = item.get("location") if isinstance(item.get("location"), dict) else {}
                city = item.get("city") or loc_obj.get("city")
                state = item.get("state") or loc_obj.get("region")
                country = item.get("country") or loc_obj.get("country")
                workplace = str(loc_obj.get("workplace") or "").strip().lower()
                is_remote = bool(item.get("telecommuting") or workplace == "remote")
                work_mode_hint = workplace if workplace else ("remote" if is_remote else None)
                loc_parts = [str(p) for p in (city, state, country) if p]
                if is_remote:
                    loc_parts.insert(0, "Remote")
                api_comp = str(data.get("name") or "").strip() or None
                resolved_comp = (
                    api_comp
                    if (api_comp and is_slug_derived_name(source.company_name, token))
                    else (source.company_name or api_comp or token)
                )
                records.append(
                    RawJobEnvelope(
                        source_key=source.source_key,
                        adapter=self.adapter_name,
                        source_record_id=str(item.get("shortcode") or "").strip() or None,
                        company_raw=resolved_comp,
                        company_external_id=f"workable:{token.lower()}",
                        company_website_raw=source.company_website,
                        company_description_raw=data.get("description"),
                        title_raw=title,
                        location_raw=", ".join(loc_parts) if loc_parts else None,
                        work_mode_hint=work_mode_hint,
                        description_html=item.get("description") or "",
                        posting_url=job_url,
                        application_url=str(item.get("application_url") or job_url).strip(),
                        department_raw=item.get("department"),
                        source_category=item.get("department"),
                        employment_type_raw=item.get("employment_type"),
                        posted_at=parse_iso_dt(item.get("published_on")),
                        etag=etag,
                        raw_hash=compute_raw_hash(item),
                        is_aggregator=False,
                        verified_on_ats=True,
                        source_evidence=[f"workable_board:{token}"],
                        raw_payload=item,
                    )
                )
            return success_receipt(source, records, started=started, pages_fetched=1, truncated=truncated, http_status=status_code)
        except Exception as exc:
            return failure_receipt(source, exc, started=started, records=records, pages_fetched=1)


class SmartRecruitersAdapter(SourceAdapter):
    adapter_name = "smartrecruiters"

    def fetch(self, source: SourceConfig, http: BoundedHttpClient, max_jobs: int = 500) -> FetchReceipt:
        started = time.monotonic()
        records: List[RawJobEnvelope] = []
        pages = 0
        last_status: Optional[int] = None
        try:
            token = unquote(require_board_token(source, self.adapter_name)).strip()
            enc_token = quote(token, safe="")
            limit = min(100, max_jobs)
            offset = 0
            truncated = False

            while pages < source.max_pages:
                url = f"https://api.smartrecruiters.com/v1/companies/{enc_token}/postings?limit={limit}&offset={offset}"
                data, last_status, etag = http.get_json(
                    url,
                    timeout_seconds=source.timeout_seconds,
                    max_bytes=source.max_response_bytes,
                    min_interval_seconds=source.min_request_interval_seconds,
                )
                pages += 1
                if not isinstance(data, dict) or not isinstance(data.get("content"), list):
                    raise InvalidPayloadShapeError("SmartRecruiters response missing 'content' list")

                items = data["content"]
                total_found = int(data.get("totalFound") or len(items))
                if not items:
                    break

                for item in items:
                    if len(records) >= max_jobs:
                        truncated = True
                        break
                    if not isinstance(item, dict):
                        continue
                    job_id = str(item.get("id") or "").strip()
                    title = str(item.get("name") or "").strip()
                    posting_url = (
                        f"https://jobs.smartrecruiters.com/{enc_token}/{quote(job_id, safe='')}"
                        if job_id
                        else str(item.get("ref") or "").strip()
                    )
                    if not posting_url or not title:
                        continue

                    # Defer per-job detail HTML fetch to enrich_envelope() so unchanged jobs make ZERO detail HTTP calls!
                    loc = item.get("location") or {}
                    loc_parts = []
                    country_code: Optional[str] = None
                    if isinstance(loc, dict):
                        if loc.get("remote"):
                            loc_parts.append("Remote")
                        if loc.get("country"):
                            country_code = str(loc["country"]).strip() or None
                        for k in ("city", "region", "country"):
                            if loc.get(k):
                                loc_parts.append(str(loc[k]))
                    dept = (item.get("department") or {}).get("label") if isinstance(item.get("department"), dict) else None
                    exp = (item.get("experienceLevel") or {}).get("label") if isinstance(item.get("experienceLevel"), dict) else None
                    emp = (item.get("typeOfEmployment") or {}).get("label") if isinstance(item.get("typeOfEmployment"), dict) else None

                    api_comp = str((item.get("company") or {}).get("name") or "").strip() or None
                    resolved_comp = (
                        api_comp
                        if (api_comp and is_slug_derived_name(source.company_name, token))
                        else (source.company_name or api_comp or token)
                    )
                    records.append(
                        RawJobEnvelope(
                            source_key=source.source_key,
                            adapter=self.adapter_name,
                            source_record_id=job_id or None,
                            company_raw=resolved_comp,
                            company_external_id=f"smartrecruiters:{token.lower()}",
                            company_website_raw=source.company_website,
                            title_raw=title,
                            location_raw=", ".join(loc_parts) if loc_parts else None,
                            country_code_hint=country_code,
                            work_mode_hint="remote" if isinstance(loc, dict) and loc.get("remote") else None,
                            description_html="",
                            description_raw=title,
                            posting_url=posting_url,
                            application_url=posting_url,
                            department_raw=dept,
                            source_category=dept,
                            experience_raw=exp,
                            employment_type_raw=emp,
                            posted_at=parse_iso_dt(item.get("releasedDate")),
                            etag=etag,
                            raw_hash=compute_raw_hash(item),
                            is_aggregator=False,
                            verified_on_ats=True,
                            source_evidence=[f"smartrecruiters_board:{token}"],
                            raw_payload=item,
                        )
                    )

                offset += len(items)
                if offset >= total_found:
                    break
                if len(records) >= max_jobs or pages >= source.max_pages:
                    truncated = True
                    break

            return success_receipt(source, records, started=started, pages_fetched=pages, truncated=truncated, http_status=last_status)
        except Exception as exc:
            return failure_receipt(source, exc, started=started, records=records, pages_fetched=pages)

    def enrich_envelope(
        self,
        envelope: RawJobEnvelope,
        source: SourceConfig,
        http: BoundedHttpClient,
    ) -> RawJobEnvelope:
        """Fetch full SmartRecruiters jobAd HTML ONLY for new or changed postings."""
        if envelope.description_html or not envelope.source_record_id or not source.board_token:
            return envelope
        desc_html = self._fetch_detail_html(source.board_token.strip(), envelope.source_record_id, source, http)
        if not desc_html:
            return envelope
        return envelope.model_copy(update={"description_html": desc_html, "description_raw": ""})

    @staticmethod
    def _fetch_detail_html(token: str, job_id: str, source: SourceConfig, http: BoundedHttpClient) -> str:
        """Fetch detail HTML; propagate transport/HTTP errors so transient failures quarantine & retry instead of caching stubs."""
        if not job_id:
            return ""
        enc_token = quote(unquote(token).strip(), safe="")
        detail_url = f"https://api.smartrecruiters.com/v1/companies/{enc_token}/postings/{quote(job_id, safe='')}"
        detail, _, _ = http.get_json(
            detail_url,
            timeout_seconds=source.timeout_seconds,
            max_bytes=source.max_response_bytes,
            min_interval_seconds=source.min_request_interval_seconds,
        )
        if not isinstance(detail, dict):
            return ""
        sections = (detail.get("jobAd") or {}).get("sections") or {}
        if not isinstance(sections, dict):
            return ""
        parts: List[str] = []
        for sec in sections.values():
            if isinstance(sec, dict):
                heading = sec.get("title") or ""
                text = sec.get("text") or ""
                if heading:
                    parts.append(f"<h3>{heading}</h3>")
                if text:
                    parts.append(str(text))
        return "\n".join(parts)
