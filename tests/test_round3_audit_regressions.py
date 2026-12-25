"""Regression tests locking down every Round 3 Principal Engineer audit P0/P1/P2 finding."""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
import json
import unittest
from unittest.mock import patch

import httpx
from pydantic_ai.messages import ModelMessage, ModelResponse, TextPart
from pydantic_ai.models.function import AgentInfo, FunctionModel
from sqlalchemy import select

from jobfindr_etl.adapters import BoundedHttpClient, SourceAdapter, get_adapter
from jobfindr_etl.adapters.llm import PydanticAIJobExtractionAdapter
from jobfindr_etl.cli import main as cli_main
from jobfindr_etl.config import ETLSettings
from jobfindr_etl.db.models import (
    IngestionRunORM,
    JobORM,
    JobRevisionORM,
    QuarantineRecordORM,
)
from jobfindr_etl.geography import detect_work_mode, extract_geography_facts, is_job_visible_for_country
from jobfindr_etl.normalization import normalize_raw_job
from jobfindr_etl.pipeline import JobfindrPipeline
from jobfindr_etl.ports.llm import LLMBudgetTracker
from jobfindr_etl.schemas import FetchReceipt, RawJobEnvelope, SourceConfig, WorkMode
from jobfindr_etl.store import make_sqlite_store


class _StaticAdapter(SourceAdapter):
    adapter_name = "r3_static"

    def __init__(self, records):
        self._records = records

    def fetch(self, source: SourceConfig, http: BoundedHttpClient, max_jobs: int = 500) -> FetchReceipt:
        return FetchReceipt(
            source_key=source.source_key,
            source_kind=source.source_kind,
            status="complete",
            is_complete_snapshot=True,
            records=list(self._records),
            fetched_count=len(self._records),
            pages_fetched=1,
            truncated=False,
            http_status=200,
        )


class TestRound3AuditRegressions(unittest.TestCase):
    # P0-2: SmartRecruiters ISO-2 country codes ("ng", "gb", "de") parsed deterministically
    def test_smartrecruiters_iso2_country_codes_parsed_and_nigeria_visible(self):
        def handler(request: httpx.Request) -> httpx.Response:
            if "/postings/sr-ng" in str(request.url):
                return httpx.Response(
                    200,
                    json={"jobAd": {"sections": {"desc": {"title": "About", "text": "<p>Build fintech APIs.</p>"}}}},
                )
            return httpx.Response(
                200,
                json={
                    "totalFound": 1,
                    "content": [
                        {
                            "id": "sr-ng",
                            "name": "Backend Engineer",
                            "location": {"remote": True, "country": "ng"},
                            "company": {"name": "Wise"},
                        }
                    ],
                },
            )

        client = httpx.Client(transport=httpx.MockTransport(handler))
        http = BoundedHttpClient(max_retries=1, client=client, sleep_fn=lambda _: None)
        try:
            adapter = get_adapter("smartrecruiters")
            src = SourceConfig(source_key="smartrecruiters:wise", adapter="smartrecruiters", board_token="Wise")
            receipt = adapter.fetch(src, http)
            self.assertEqual(receipt.fetched_count, 1)
            self.assertEqual(receipt.records[0].country_code_hint, "ng")
            norm = normalize_raw_job(receipt.records[0])
            self.assertIn("NG", norm.geography.allowed_work_countries)
            self.assertTrue(norm.geography.nigeria_applicable)
        finally:
            client.close()

    # P0-3: Open job whose deadline passes overnight MUST expire on Day 2 unchanged run
    def test_open_job_whose_deadline_passes_overnight_closes_on_day2(self):
        future_day = (datetime.now(timezone.utc) + timedelta(days=2)).strftime("%Y-%m-%d")
        past_day = "2020-01-01"
        env = RawJobEnvelope(
            source_key="ashby:posthog",
            adapter="r3_static",
            source_record_id="dl-1",
            company_raw="PostHog",
            title_raw="Software Engineer",
            location_raw="Remote - Worldwide",
            description_raw="Build analytics globally.",
            posting_url="https://jobs.ashbyhq.com/posthog/dl-1",
            application_url="https://jobs.ashbyhq.com/posthog/dl-1",
            application_deadline_raw=future_day,
            raw_hash="same-hash",
            raw_payload={"id": "dl-1"},
        )
        store = make_sqlite_store(":memory:")
        try:
            store.ensure_schema()
            src = SourceConfig(source_key="ashby:posthog", adapter="r3_static")
            pipe = JobfindrPipeline(
                settings=ETLSettings(enable_ats_discovery=False),
                store=store,
                sources=[src],
                adapters={"r3_static": _StaticAdapter([env])},
            )
            m1 = pipe.run()
            self.assertEqual(m1.new, 1)
            self.assertEqual(m1.closed, 0)

            # Simulate deadline passing overnight in canonical DB while upstream payload stays identical
            with store._session() as session:
                rev = session.scalars(select(JobRevisionORM)).one()
                rev.application_deadline = past_day
                session.commit()

            env_day2 = env.model_copy(update={"application_deadline_raw": past_day})
            pipe2 = JobfindrPipeline(
                settings=ETLSettings(enable_ats_discovery=False),
                store=store,
                sources=[src],
                adapters={"r3_static": _StaticAdapter([env_day2])},
            )
            m2 = pipe2.run()
            self.assertEqual(m2.closed, 1)
            self.assertEqual(m2.unchanged, 0)

            with store._session() as session:
                job = session.scalars(select(JobORM)).one()
                self.assertEqual(job.active_state, "closed")
        finally:
            store.close()

    # P0-4: Himalayas pagination handles 20-item pages & rolling feeds never falsely assert complete snapshots
    def test_himalayas_20_per_page_pagination_and_jobicy_rolling_window_never_complete_snapshot(self):
        himalayas_offsets = []

        def handler(request: httpx.Request) -> httpx.Response:
            url = str(request.url)
            if "himalayas.app" in url:
                offset = int(request.url.params.get("offset", "0"))
                himalayas_offsets.append(offset)
                return httpx.Response(
                    200,
                    json={
                        "totalCount": 500,
                        "limit": 20,
                        "jobs": [
                            {
                                "guid": f"https://himalayas.app/jobs/{offset + i}",
                                "applicationLink": f"https://himalayas.app/jobs/{offset + i}/apply",
                                "title": f"Engineer {offset + i}",
                                "companyName": "HimCo",
                                "locationRestrictions": ["Worldwide"],
                                "description": "<p>Remote role.</p>",
                            }
                            for i in range(20)
                        ],
                    },
                )
            if "jobicy.com" in url:
                return httpx.Response(
                    200,
                    json={
                        "jobs": [
                            {
                                "id": 1,
                                "url": "https://jobicy.com/jobs/1",
                                "jobTitle": "Engineer",
                                "companyName": "JobicyCo",
                                "jobIndustry": ["Engineering"],
                                "jobGeo": "Worldwide",
                                "jobDescription": "<p>Build things.</p>",
                            }
                        ]
                    },
                )
            return httpx.Response(404)

        client = httpx.Client(transport=httpx.MockTransport(handler))
        http = BoundedHttpClient(max_retries=1, client=client, sleep_fn=lambda _: None)
        try:
            r_h = get_adapter("himalayas").fetch(
                SourceConfig(source_key="feed:himalayas", adapter="himalayas", source_kind="feed", max_pages=2),
                http,
            )
            # Must fetch BOTH page 1 (offset=0) and page 2 (offset=20), NOT stop on page 1!
            self.assertEqual(himalayas_offsets, [0, 20])
            self.assertEqual(r_h.fetched_count, 40)
            self.assertFalse(r_h.is_complete_snapshot)

            r_j = get_adapter("jobicy").fetch(
                SourceConfig(source_key="feed:jobicy", adapter="jobicy", source_kind="feed"),
                http,
            )
            self.assertFalse(r_j.is_complete_snapshot)
            # P1-5: Jobicy jobIndustry must NOT leak into company_industry_raw!
            self.assertIsNone(r_j.records[0].company_industry_raw)
        finally:
            client.close()

    # P0-5: Oversized strings bounded safely for PostgreSQL VARCHAR(N) columns
    def test_postgres_varchar_bounds_enforced_deterministically(self):
        long_id = "https://himalayas.app/companies/very-long/" + ("x" * 300)
        env = RawJobEnvelope(
            source_key="feed:himalayas",
            adapter="himalayas",
            source_record_id=long_id,
            company_raw="LongCo",
            company_industry_raw="A" * 200,
            title_raw="Software Engineer",
            location_raw="Worldwide",
            description_raw="Build backend systems globally.",
            posting_url="https://himalayas.app/jobs/1",
            application_url="https://himalayas.app/jobs/1",
            employment_type_raw="B" * 120,
            salary_currency="INVALID_LONG_CURRENCY",
            application_deadline_raw="C" * 100,
            raw_hash="bound-h1",
        )
        norm = normalize_raw_job(env)
        self.assertLessEqual(len(norm.source_record_id or ""), 256)
        self.assertTrue((norm.source_record_id or "").startswith("sha256:"))
        self.assertIsNone(norm.salary_currency)
        self.assertLessEqual(len(norm.employment_type or ""), 64)
        self.assertLessEqual(len(norm.company_industry or ""), 128)
        self.assertLessEqual(len(norm.application_deadline or ""), 64)

    # P0-6: Invalid --source fails BEFORE opening an orphaned `running` ingestion_runs row
    def test_invalid_source_filter_does_not_strand_running_ingestion_run(self):
        store = make_sqlite_store(":memory:")
        try:
            store.ensure_schema()
            src = SourceConfig(source_key="ashby:posthog", adapter="ashby", board_token="posthog")
            pipe = JobfindrPipeline(
                settings=ETLSettings(enable_ats_discovery=False),
                store=store,
                sources=[src],
            )
            with self.assertRaises(ValueError):
                pipe.run(source_filter="nonexistent_source")

            with store._session() as session:
                runs = session.scalars(select(IngestionRunORM)).all()
                self.assertEqual(len(runs), 0)
        finally:
            store.close()

    # P0-7: "excluding South Africa" does NOT falsely exclude Nigeria
    def test_excluding_south_africa_does_not_exclude_nigeria(self):
        facts = extract_geography_facts(
            "Remote - Worldwide",
            "Software Engineer",
            "Open worldwide, excluding South Africa due to entity setup.",
        )
        self.assertNotIn("NG", facts.excluded_countries)
        self.assertTrue(facts.nigeria_applicable)
        self.assertTrue(is_job_visible_for_country(facts, "NG"))

    # P1-1: Workable nested location/workplace & detect_work_mode title vs on_site precedence
    def test_workable_nested_location_workplace_and_detect_work_mode_onsite_precedence(self):
        mode = detect_work_mode(
            "New York, NY (On-site)",
            "Director of Worldwide Sales",
            "Join our NYC office.",
            hint="on_site",
        )
        self.assertEqual(mode, WorkMode.ONSITE)

        def handler(request: httpx.Request) -> httpx.Response:
            return httpx.Response(
                200,
                json={
                    "name": "NestCo",
                    "jobs": [
                        {
                            "shortcode": "W1",
                            "title": "Product Designer",
                            "url": "https://apply.workable.com/nestco/j/W1/",
                            "location": {"city": "London", "country": "United Kingdom", "workplace": "hybrid"},
                            "description": "<p>Hybrid London role.</p>",
                        }
                    ],
                },
            )

        client = httpx.Client(transport=httpx.MockTransport(handler))
        http = BoundedHttpClient(max_retries=1, client=client, sleep_fn=lambda _: None)
        try:
            receipt = get_adapter("workable").fetch(
                SourceConfig(source_key="workable:nestco", adapter="workable", board_token="nestco"),
                http,
            )
            self.assertEqual(receipt.fetched_count, 1)
            self.assertEqual(receipt.records[0].work_mode_hint, "hybrid")
            norm = normalize_raw_job(receipt.records[0])
            self.assertEqual(norm.work_mode, WorkMode.HYBRID)
        finally:
            client.close()

    # P1-2: SmartRecruiters transient detail error quarantines instead of permanently caching stub
    def test_smartrecruiters_detail_503_quarantines_instead_of_caching_stub(self):
        def handler(request: httpx.Request) -> httpx.Response:
            if "/postings/sr-503" in str(request.url):
                return httpx.Response(503, text="Service unavailable")
            return httpx.Response(
                200,
                json={
                    "totalFound": 1,
                    "content": [
                        {
                            "id": "sr-503",
                            "name": "Data Engineer",
                            "location": {"remote": True, "country": "ng"},
                            "company": {"name": "Wise"},
                        }
                    ],
                },
            )

        client = httpx.Client(transport=httpx.MockTransport(handler))
        http = BoundedHttpClient(max_retries=1, client=client, sleep_fn=lambda _: None)
        store = make_sqlite_store(":memory:")
        try:
            store.ensure_schema()
            src = SourceConfig(source_key="smartrecruiters:wise", adapter="smartrecruiters", board_token="Wise")
            m = JobfindrPipeline(
                settings=ETLSettings(enable_ats_discovery=False),
                store=store,
                http_client=http,
                sources=[src],
            ).run()
            self.assertEqual(m.quarantined, 1)
            self.assertEqual(m.new, 0)
            with store._session() as session:
                q = session.scalars(select(QuarantineRecordORM)).one()
                self.assertEqual(q.reason_code, "detail_fetch_failed")
        finally:
            store.close()
            client.close()

    # P1-3: Closed changed job closes exactly once
    def test_closed_changed_job_closes_once(self):
        env_open = RawJobEnvelope(
            source_key="greenhouse:one",
            adapter="r3_static",
            source_record_id="c-1",
            company_raw="OneCo",
            title_raw="Software Engineer",
            location_raw="Remote - Worldwide",
            description_raw="Build APIs globally.",
            posting_url="https://boards.greenhouse.io/one/jobs/c-1",
            application_url="https://boards.greenhouse.io/one/jobs/c-1",
            raw_hash="h-open",
            raw_payload={"v": 1},
        )
        env_closed = env_open.model_copy(
            update={"application_deadline_raw": "2020-01-01", "raw_hash": "h-closed", "raw_payload": {"v": 2}}
        )
        store = make_sqlite_store(":memory:")
        try:
            store.ensure_schema()
            src = SourceConfig(source_key="greenhouse:one", adapter="r3_static")
            JobfindrPipeline(
                settings=ETLSettings(enable_ats_discovery=False),
                store=store,
                sources=[src],
                adapters={"r3_static": _StaticAdapter([env_open])},
            ).run()
            m2 = JobfindrPipeline(
                settings=ETLSettings(enable_ats_discovery=False),
                store=store,
                sources=[src],
                adapters={"r3_static": _StaticAdapter([env_closed])},
            ).run()
            self.assertEqual(m2.closed, 1)
            with store._session() as session:
                self.assertEqual(session.scalars(select(JobORM)).one().active_state, "closed")
        finally:
            store.close()

    # P1-4: Exhausted PydanticAI retries still record actual billable calls in budget tracker
    def test_pydantic_ai_exhausted_retries_still_record_budget_calls(self):
        def always_bad(messages: list[ModelMessage], info: AgentInfo) -> ModelResponse:
            return ModelResponse(parts=[TextPart("totally invalid json")])

        recorded = []
        budget = LLMBudgetTracker(
            max_calls_per_run=10,
            max_calls_per_month=100,
            max_tokens_per_run=100000,
            on_usage=lambda calls, tokens: (recorded.append(calls) or sum(recorded)),
        )
        adapter = PydanticAIJobExtractionAdapter(model=FunctionModel(always_bad), budget=budget, retries=1)
        rec = normalize_raw_job(
            RawJobEnvelope(
                source_key="feed:test",
                adapter="remotive",
                company_raw="TestCo",
                title_raw="Generalist",
                location_raw="Remote",
                description_raw="A long vague paragraph with no structured fields at all for testing retry budgets.",
                posting_url="https://example.com/j/2",
                application_url="https://example.com/j/2",
                raw_hash="h2",
            )
        )
        with self.assertRaises(Exception):
            adapter.extract_and_merge(rec, ["occupation", "geography"])
        # Initial attempt + 1 retry = 2 billable requests recorded even though run_sync raised!
        self.assertGreaterEqual(budget.run_calls, 2)
        self.assertEqual(sum(recorded), budget.run_calls)

    # CLI smoke test for subparser check-config
    def test_cli_check_config_subparser_succeeds(self):
        with patch("jobfindr_etl.cli.load_settings", return_value=ETLSettings(
                canonical_db_url="postgresql://localhost:5433/jobfindr")):
            rc = cli_main(["check-config"])
        self.assertEqual(rc, 0)

    def test_semantic_country_or_work_mode_change_updates_normalized_hash_and_revision(self):
        env_ng = RawJobEnvelope(
            source_key="smartrecruiters:wise",
            adapter="r3_static",
            source_record_id="sr-hash-1",
            company_raw="Wise",
            title_raw="Backend Engineer",
            location_raw="Remote",
            country_code_hint="ng",
            work_mode_hint="remote",
            description_raw="Build payments infrastructure.",
            posting_url="https://jobs.smartrecruiters.com/Wise/sr-hash-1",
            application_url="https://jobs.smartrecruiters.com/Wise/sr-hash-1",
            raw_hash="raw-v1",
            raw_payload={"v": 1},
        )
        # Same title, location_raw ("Remote"), and description_raw, but structured country changed NG -> DE!
        env_de = env_ng.model_copy(update={"country_code_hint": "de", "raw_hash": "raw-v2", "raw_payload": {"v": 2}})
        store = make_sqlite_store(":memory:")
        try:
            store.ensure_schema()
            src = SourceConfig(source_key="smartrecruiters:wise", adapter="r3_static")
            JobfindrPipeline(
                settings=ETLSettings(enable_ats_discovery=False),
                store=store,
                sources=[src],
                adapters={"r3_static": _StaticAdapter([env_ng])},
            ).run()
            m2 = JobfindrPipeline(
                settings=ETLSettings(enable_ats_discovery=False),
                store=store,
                sources=[src],
                adapters={"r3_static": _StaticAdapter([env_de])},
            ).run()
            self.assertEqual(m2.changed, 1)
            with store._session() as session:
                job = session.scalars(select(JobORM)).one()
                rev = session.get(JobRevisionORM, job.current_revision_id)
                self.assertEqual(rev.allowed_work_countries, ["DE"])
                self.assertFalse(rev.nigeria_applicable)
        finally:
            store.close()

    def test_round5_onsite_v0_filter_lru_source_order_empty_db_failure_and_llm_geo_provenance(self):
        from jobfindr_etl.db.models import JobSourceORM, utc_now
        from jobfindr_etl.ports.llm import CompactExtractionModel, validate_and_merge_compact_result
        from jobfindr_etl.geography import eligible_for_v0

        # 1. Onsite/hybrid EMEA role without visa sponsorship is NOT projected to V0 nigeria_default
        onsite_emea = normalize_raw_job(
            RawJobEnvelope(
                source_key="greenhouse:londonco",
                adapter="greenhouse",
                source_record_id="on-1",
                company_raw="LondonCo",
                title_raw="Office Operations Lead",
                location_raw="London, EMEA (On-site)",
                work_mode_hint="on_site",
                description_raw="Manage our physical London office.",
                posting_url="https://boards.greenhouse.io/londonco/jobs/1",
                application_url="https://boards.greenhouse.io/londonco/jobs/1",
                raw_hash="on-h1",
            )
        )
        self.assertEqual(onsite_emea.work_mode, WorkMode.ONSITE)
        self.assertFalse(eligible_for_v0(onsite_emea))

        # Onsite Lagos role IS projected to V0 nigeria_default
        onsite_lagos = normalize_raw_job(
            RawJobEnvelope(
                source_key="lever:lagosco",
                adapter="lever",
                source_record_id="ng-1",
                company_raw="LagosCo",
                title_raw="Network Engineer",
                location_raw="Lagos, Nigeria (On-site)",
                work_mode_hint="on_site",
                description_raw="Maintain data center hardware in Lagos.",
                posting_url="https://jobs.lever.co/lagosco/ng-1",
                application_url="https://jobs.lever.co/lagosco/ng-1",
                raw_hash="ng-h1",
            )
        )
        self.assertTrue(eligible_for_v0(onsite_lagos))

        # 2. Non-geography LLM enrichment preserves deterministic field_provenance["geography"]
        det_rec = normalize_raw_job(
            RawJobEnvelope(
                source_key="ashby:acme",
                adapter="ashby",
                source_record_id="a-1",
                company_raw="Acme",
                title_raw="Generalist",
                location_raw="Remote - Africa",
                work_mode_hint="remote",
                description_raw="Coordinate cross-functional operations across Africa.",
                posting_url="https://jobs.ashbyhq.com/acme/a-1",
                application_url="https://jobs.ashbyhq.com/acme/a-1",
                raw_hash="a-h1",
            )
        )
        self.assertEqual(det_rec.field_provenance["geography"].method, "rule")
        merged = validate_and_merge_compact_result(
            det_rec,
            CompactExtractionModel(cat="operations", fam="business_ops"),
            model_id="openai-responses:gpt-5-nano",
        )
        self.assertEqual(merged.occupation_category, "operations")
        self.assertEqual(merged.field_provenance["geography"].method, "rule")

        # 3. Empty DB sources in production mode (sources=None) marks run "failed", and
        #    list_enabled_job_sources prioritizes newly-discovered (NULL last_run_at) & oldest last_run_at first!
        store = make_sqlite_store(":memory:")
        try:
            store.ensure_schema()
            empty_metrics = JobfindrPipeline(
                settings=ETLSettings(enable_ats_discovery=False),
                store=store,
            ).run()
            self.assertEqual(empty_metrics.status, "failed")

            now = utc_now()
            store.upsert_job_source(SourceConfig(source_key="ashby:aaa", adapter="ashby", board_token="aaa"))
            store.upsert_job_source(SourceConfig(source_key="workable:zzz", adapter="workable", board_token="zzz"))
            store.upsert_job_source(SourceConfig(source_key="lever:mmm", adapter="lever", board_token="mmm"))
            with store._session() as session:
                session.get(JobSourceORM, "ashby:aaa").last_run_at = now
                session.get(JobSourceORM, "lever:mmm").last_run_at = now - timedelta(hours=12)
                # workable:zzz keeps last_run_at = None (newly discovered!)
                session.commit()
            ordered_keys = [s.source_key for s in store.list_enabled_job_sources()]
            self.assertEqual(ordered_keys, ["workable:zzz", "lever:mmm", "ashby:aaa"])
        finally:
            store.close()

    def test_company_db_cache_avoids_repeated_board_metadata_fetches_and_extracts_website_bio_and_summary(self):
        from jobfindr_etl.db.models import CompanyORM

        board_info_calls = 0

        def handler(request: httpx.Request) -> httpx.Response:
            nonlocal board_info_calls
            url = str(request.url)
            if url == "https://boards-api.greenhouse.io/v1/boards/odinlabs":
                board_info_calls += 1
                return httpx.Response(200, json={"name": "Odin Labs", "content": ""})
            if "boards-api.greenhouse.io/v1/boards/odinlabs/jobs" in url:
                return httpx.Response(
                    200,
                    json={
                        "jobs": [
                            {
                                "id": 101,
                                "title": "Senior Backend Engineer",
                                "company_name": "Odin Labs",
                                "absolute_url": "https://job-boards.greenhouse.io/odinlabs/jobs/101",
                                "location": {"name": "Remote - Africa"},
                                "content": (
                                    "<h3>About Odin</h3>"
                                    "<p>Odin Labs (https://odinlabs.ai) builds workforce visibility infrastructure "
                                    "for global distributed teams across emerging and developed markets.</p>"
                                    "<h3>Responsibilities</h3><ul><li>Design resilient Python services.</li></ul>"
                                ),
                            },
                            {
                                "id": 102,
                                "title": "Product Designer",
                                "company_name": "Odin Labs",
                                "absolute_url": "https://job-boards.greenhouse.io/odinlabs/jobs/102",
                                "location": {"name": "Remote - EMEA"},
                                "content": (
                                    "<p>Design intuitive workflows for enterprise teams across EMEA timezones "
                                    "collaborating closely with product and engineering.</p>"
                                ),
                            },
                        ]
                    },
                )
            return httpx.Response(404)

        client = httpx.Client(transport=httpx.MockTransport(handler))
        http = BoundedHttpClient(max_retries=1, client=client, sleep_fn=lambda _: None)
        store = make_sqlite_store(":memory:")
        try:
            store.ensure_schema()
            # Start with HUMANIZED slug company_name="Odinlabs" (exact discovery.py output!) to verify upgrade!
            src = SourceConfig(
                source_key="greenhouse:odinlabs",
                adapter="greenhouse",
                board_token="odinlabs",
                company_name="Odinlabs",
            )
            pipe = JobfindrPipeline(
                settings=ETLSettings(enable_ats_discovery=False),
                store=store,
                http_client=http,
                sources=[src],
            )
            with patch.object(store, "_resolve_or_upsert_company", wraps=store._resolve_or_upsert_company) as resolve:
                m1 = pipe.run()
                self.assertEqual(resolve.call_count, 1)
            self.assertEqual(m1.new, 2)
            # Board metadata called AT MOST once for the entire board (not per job!)
            self.assertEqual(board_info_calls, 1)

            with store._session() as session:
                comp = session.scalars(select(CompanyORM)).one()
                self.assertEqual(comp.canonical_name, "Odin Labs")
                self.assertEqual(comp.website_url, "https://odinlabs.ai")
                self.assertEqual(comp.normalized_domain, "odinlabs.ai")
                self.assertIn("workforce visibility infrastructure", comp.description or "")

                rev1 = session.scalars(
                    select(JobRevisionORM).where(JobRevisionORM.title == "Senior Backend Engineer")
                ).one()
                # Summary MUST skip the 10-char "About Odin" heading and include substantive text!
                self.assertGreater(len(rev1.summary or ""), 60)
                self.assertNotEqual(rev1.summary, "About Odin")

            # Run 2 with a new 3rd job: catalog.companies now has website_url + description + cased name cached,
            # so fetch_board_company_info MUST NOT be called again (board_info_calls stays 1)!
            def handler_run2(request: httpx.Request) -> httpx.Response:
                nonlocal board_info_calls
                url = str(request.url)
                if url == "https://boards-api.greenhouse.io/v1/boards/odinlabs":
                    board_info_calls += 1
                    return httpx.Response(200, json={"name": "Odin Labs", "content": ""})
                return httpx.Response(
                    200,
                    json={
                        "jobs": [
                            {
                                "id": 103,
                                "title": "Data Analyst",
                                "absolute_url": "https://job-boards.greenhouse.io/odinlabs/jobs/103",
                                "location": {"name": "Remote - Nigeria"},
                                "content": "<p>Analyze product funnels and operational metrics remotely from Lagos.</p>",
                            }
                        ]
                    },
                )

            with httpx.Client(transport=httpx.MockTransport(handler_run2)) as c2:
                m2 = JobfindrPipeline(
                    settings=ETLSettings(enable_ats_discovery=False),
                    store=store,
                    http_client=BoundedHttpClient(max_retries=1, client=c2, sleep_fn=lambda _: None),
                    sources=[src],
                ).run()
                self.assertEqual(m2.new, 1)
                self.assertEqual(board_info_calls, 1)
        finally:
            store.close()
            client.close()

    def test_reused_pipeline_reports_only_this_run_and_preserves_monthly_limits(self):
        store = make_sqlite_store(":memory:")
        store.ensure_schema()
        self.addCleanup(store.close)
        source = SourceConfig(source_key="lever:example", adapter="lever", board_token="example")
        records = [RawJobEnvelope(
            source_key=source.source_key, adapter=source.adapter, source_record_id="1",
            company_raw="Example", title_raw="Generalist", location_raw="Remote",
            description_raw="Coordinate internal initiatives across departments and provide weekly progress updates.",
            posting_url="https://jobs.lever.co/example/1", application_url="https://jobs.lever.co/example/1",
            raw_hash="a",
        )]

        class Metered:
            enabled = True
            model_id = "test"
            budget = LLMBudgetTracker(1, 2, 2500)

            def extract_and_merge(self, record, missing_groups):
                if not self.budget.can_call():
                    raise AssertionError("Unexpected budget exhaustion")
                self.budget.record(2100, cached_input_tokens=150)
                return record

        llm = Metered()
        pipe = JobfindrPipeline(ETLSettings(), store, sources=[source],
                                llm_extractor=llm, adapters={source.adapter: _StaticAdapter(records)})
        self.addCleanup(pipe.close)
        first = pipe.run()
        self.assertEqual((first.llm_calls, first.llm_tokens), (1, 2100))
        second = pipe.run()
        self.assertEqual((second.llm_calls, second.llm_tokens, llm.budget.run_cached_input_tokens), (0, 0, 0))
        self.assertEqual(llm.budget.prior_monthly_calls, 1)
        records[0] = records[0].model_copy(update={"raw_hash": "b", "title_raw": "Generalist II"})
        third = pipe.run()
        self.assertEqual((third.llm_calls, third.llm_tokens), (1, 2100))
        fourth = pipe.run()
        self.assertEqual(fourth.llm_calls, 0)
        self.assertFalse(llm.budget.can_call())
        llm.budget.begin_run(0)
        self.assertTrue(llm.budget.can_call())
        self.assertIsNone(llm.budget.on_usage)

    def test_company_only_changes_upgrade_the_existing_board_profile(self):
        store = make_sqlite_store(":memory:")
        store.ensure_schema()
        self.addCleanup(store.close)
        source = SourceConfig(source_key="greenhouse:gitlab", adapter="greenhouse", board_token="gitlab")
        job = RawJobEnvelope(
            source_key=source.source_key, adapter=source.adapter, source_record_id="1",
            company_external_id=source.source_key, company_raw="Gitlab", title_raw="Engineer",
            location_raw="Remote - Worldwide", description_raw="Build APIs worldwide.",
            posting_url="https://boards.greenhouse.io/gitlab/jobs/1",
            application_url="https://boards.greenhouse.io/gitlab/jobs/1", raw_hash="a",
        )
        records = [job]
        pipe = JobfindrPipeline(ETLSettings(), store, sources=[source],
                                adapters={source.adapter: _StaticAdapter(records)})
        self.addCleanup(pipe.close)
        self.assertEqual(pipe.run().new, 1)
        first = store.get_cached_company_profile(source.source_key)
        records[0] = job.model_copy(update={"company_raw": "GitLab", "raw_hash": "b"})
        self.assertEqual(pipe.run().changed, 1)
        records[0] = records[0].model_copy(update={"company_website_raw": "https://gitlab.com",
                                                  "company_description_raw": "Company profile", "raw_hash": "c"})
        self.assertEqual(pipe.run().changed, 1)
        current = store.get_cached_company_profile(source.source_key)
        self.assertEqual(first.company_id, current.company_id)
        self.assertEqual(current.canonical_name, "GitLab")
        self.assertEqual(current.website_url, "https://gitlab.com")
        self.assertEqual(current.description, "Company profile")
        self.assertEqual(pipe.run().unchanged, 1)

    def test_domain_substrings_and_candidate_sections_are_not_company_evidence(self):
        from jobfindr_etl.normalization import extract_company_description, extract_company_website

        for name, host in [("Acme Labs", "labs.com"), ("Linear", "nonlinear.com"), ("Stripe", "striped.com")]:
            self.assertIsNone(extract_company_website(None, f"https://{host} hr@{host}", name))
        for heading in ("About You", "About Us\nAbout You", "About Us\nWhat You'll Do?"):
            text = heading + "\nYou will work at Zephyr Systems to manage a global distributed team of engineers."
            self.assertIsNone(extract_company_description(text, "Zephyr Systems"))

    def test_round6_company_website_strict_match_about_you_exclusion_and_ashby_lever_hq_country_isolation(self):
        from jobfindr_etl.normalization import (
            build_job_summary,
            extract_company_description,
            extract_company_website,
        )

        # 1. P0-1: Unrelated partner/investor URLs, short subdomains, generic words, and EOR emails MUST return None!
        unrelated_body = (
            "We build AI agents on https://openai.com and https://go.pardot.com/l/123, "
            "partnering with https://cloudsecurityalliance.org. Questions? Email hr@rippling.com."
        )
        self.assertIsNone(
            extract_company_website(None, unrelated_body, "MongoDB Security Labs", "ashby:mongodb-sec")
        )
        # Matching registrable SLD succeeds cleanly even on subdomains like careers.datadoghq.com
        self.assertEqual(
            extract_company_website(None, "Apply via https://careers.datadoghq.com/openings", "Datadog", "greenhouse:datadog"),
            "https://datadoghq.com",
        )

        # 2. P1-3 & P2-3: "About You" / "About This Role" MUST NOT become company_description,
        #    and "What You'll Do?" MUST NOT become job summary!
        jd_role_only = (
            "About You\n"
            "You have 6+ years of distributed Python systems experience and love mentoring engineers.\n"
            "About This Role\n"
            "You will architect event-driven ingestion pipelines across multiple global regions."
        )
        self.assertIsNone(extract_company_description(jd_role_only, "Zephyr Systems", "ashby:zephyr"))

        summary = build_job_summary(
            "What You'll Do?\nJoin Us!\nYou will build reliable backend microservices powering real-time global payments."
        )
        self.assertFalse((summary or "").startswith("What You'll Do?"))
        self.assertIn("build reliable backend microservices", summary or "")

        # 3. P1-1: Ashby addressCountry="US" and Lever country="US" on "Remote - EMEA" or "Global | Remote"
        #    MUST NOT blind global/EMEA visibility!
        def handler(request: httpx.Request) -> httpx.Response:
            url = str(request.url)
            if "api.ashbyhq.com" in url:
                return httpx.Response(
                    200,
                    json={
                        "jobs": [
                            {
                                "id": "ash-hq-1",
                                "title": "Staff Engineer | Global | Remote",
                                "jobUrl": "https://jobs.ashbyhq.com/globalco/ash-hq-1",
                                "location": "Remote",
                                "isRemote": True,
                                "address": {"postalAddress": {"addressCountry": "US"}},
                                "descriptionPlain": "Build distributed databases remotely from anywhere.",
                            }
                        ]
                    },
                )
            if "api.lever.co" in url:
                return httpx.Response(
                    200,
                    json=[
                        {
                            "id": "lev-hq-1",
                            "text": "Backend Engineer",
                            "hostedUrl": "https://jobs.lever.co/emeaco/lev-hq-1",
                            "country": "US",
                            "workplaceType": "remote",
                            "categories": {"location": "Remote - EMEA"},
                            "descriptionBodyPlain": "Build APIs across EMEA timezones.",
                        }
                    ],
                )
            return httpx.Response(404)

        client = httpx.Client(transport=httpx.MockTransport(handler))
        http = BoundedHttpClient(max_retries=1, client=client, sleep_fn=lambda _: None)
        try:
            ash_rec = normalize_raw_job(
                get_adapter("ashby")
                .fetch(SourceConfig(source_key="ashby:globalco", adapter="ashby", board_token="globalco"), http)
                .records[0]
            )
            self.assertTrue(ash_rec.geography.global_remote)
            self.assertTrue(ash_rec.geography.nigeria_applicable)

            lev_rec = normalize_raw_job(
                get_adapter("lever")
                .fetch(SourceConfig(source_key="lever:emeaco", adapter="lever", board_token="emeaco"), http)
                .records[0]
            )
            self.assertEqual(lev_rec.geography.allowed_work_regions, ["emea"])
            self.assertNotIn("US", lev_rec.geography.allowed_work_countries)
            self.assertTrue(lev_rec.geography.nigeria_applicable)
        finally:
            client.close()


if __name__ == "__main__":
    unittest.main()
