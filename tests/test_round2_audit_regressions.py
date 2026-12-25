"""Regression tests locking down every Round 2 audit P0/P1 finding."""

from __future__ import annotations

from contextlib import redirect_stdout
from datetime import timedelta
import io
import json
from pathlib import Path
import unittest
from unittest import mock

from alembic import command
from alembic.config import Config
import httpx
from pydantic_ai.messages import ModelMessage, ModelResponse, TextPart
from pydantic_ai.models.function import AgentInfo, FunctionModel
from sqlalchemy import select

from jobfindr_etl.adapters import ADAPTER_REGISTRY, BoundedHttpClient, SourceAdapter
from jobfindr_etl.adapters.llm import PydanticAIJobExtractionAdapter
from jobfindr_etl.config import ETLSettings
from jobfindr_etl.db.models import (
    JobORM,
    JobRevisionORM,
    JobSourceORM,
    RawCaptureORM,
    utc_now,
)
from jobfindr_etl.discovery import (
    discover_and_persist_boards,
    extract_ats_candidates_from_text,
    probe_ats_board_candidate,
)
from jobfindr_etl.geography import extract_geography_facts, is_job_visible_for_country
from jobfindr_etl.normalization import extract_sections, normalize_experience_level, parse_salary
from jobfindr_etl.pipeline import ConcurrentRunError, JobfindrPipeline
from jobfindr_etl.ports.llm import LLMBudgetTracker
from jobfindr_etl.schemas import FetchReceipt, RawJobEnvelope, SourceConfig, V0ExperienceLevel
from jobfindr_etl.store import make_sqlite_store


class _StaticAdapter(SourceAdapter):
    adapter_name = "r2_static"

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


class TestRound2AuditRegressions(unittest.TestCase):
    # ------------------------------------------------------------------
    # P0-1 & P1-5: Geography & Parser correctness
    # ------------------------------------------------------------------

    def test_south_africa_does_not_leak_into_nigeria_or_africa_region(self):
        facts = extract_geography_facts(
            "Remote - South Africa",
            "Software Engineer",
            "Open to South Africa residents only.",
        )
        self.assertEqual(facts.allowed_work_countries, ["ZA"])
        self.assertNotIn("africa", facts.allowed_work_regions)
        self.assertFalse(facts.nigeria_applicable)
        self.assertFalse(is_job_visible_for_country(facts, "NG"))
        self.assertTrue(is_job_visible_for_country(facts, "ZA"))

    def test_remote_ca_and_ottawa_ca_not_misclassified_as_us(self):
        ottawa = extract_geography_facts("Ottawa, CA", "Backend Engineer", "Remote in Ottawa.")
        self.assertIn("CA", ottawa.allowed_work_countries)
        self.assertNotIn("US", ottawa.allowed_work_countries)

        remote_ca = extract_geography_facts("Remote, CA", "Backend Engineer", "Work remotely.")
        self.assertNotIn("US", remote_ca.allowed_work_countries)

    def test_conditional_us_authorization_in_worldwide_job_keeps_nigeria_visible(self):
        facts = extract_geography_facts(
            "Remote - Worldwide",
            "Senior Python Engineer",
            "Work from anywhere globally. If based in the US, must be authorized to work in the US.",
        )
        self.assertTrue(facts.global_remote)
        self.assertTrue(facts.nigeria_applicable)
        self.assertTrue(is_job_visible_for_country(facts, "NG"))

    def test_unclosed_p_tag_does_not_swallow_headings_and_bullets(self):
        raw_html = (
            "<p>Intro paragraph without closing tag"
            "<h3>Requirements</h3>"
            "<ul><li>5+ years Python experience</li><li>Strong SQL skills</li></ul>"
        )
        sections = extract_sections(raw_html, "")
        self.assertEqual(len(sections["requirements"]), 2)
        self.assertIn("5+ years Python experience", sections["requirements"])

    def test_parse_salary_ignores_billion_and_million_funding_and_finds_real_salary(self):
        low, high, curr, period, disp = parse_salary(
            None,
            None,
            None,
            None,
            None,
            "We raised $1 - $5 billion valuation and $2M - $5M ARR. No salary posted.",
        )
        self.assertIsNone(low)
        self.assertIsNone(high)
        self.assertIsNone(disp)

        low2, high2, curr2, period2, disp2 = parse_salary(
            None,
            None,
            None,
            None,
            None,
            "We manage $1 - $5 billion in assets. Compensation is $110,000 - $140,000/year.",
        )
        self.assertEqual(low2, 110000.0)
        self.assertEqual(high2, 140000.0)
        self.assertEqual(curr2, "USD")
        self.assertEqual(period2, "year")

    def test_sales_lead_qualifier_not_senior_while_tech_lead_is_senior(self):
        lvl1, _, _ = normalize_experience_level(None, "Sales Lead Qualifier", "Qualify inbound leads.")
        self.assertIsNone(lvl1)
        lvl2, _, _ = normalize_experience_level(None, "Inbound Lead Specialist", "Handle CRM leads.")
        self.assertIsNone(lvl2)
        lvl3, _, _ = normalize_experience_level(None, "Tech Lead, Backend", "Lead architecture.")
        self.assertEqual(lvl3, V0ExperienceLevel.SENIOR)

    # ------------------------------------------------------------------
    # P0-2: SmartRecruiters lazy detail fetch (0 detail HTTP calls on Day 2)
    # ------------------------------------------------------------------

    def test_smartrecruiters_lazy_detail_fetch_zero_detail_calls_on_unchanged_day2(self):
        detail_calls = 0

        def handler(request: httpx.Request) -> httpx.Response:
            nonlocal detail_calls
            url = str(request.url)
            if "/postings/sr-99" in url:
                detail_calls += 1
                return httpx.Response(
                    200,
                    json={
                        "jobAd": {
                            "sections": {
                                "jobDescription": {
                                    "title": "Responsibilities",
                                    "text": "<ul><li>Build distributed Python services worldwide.</li></ul>",
                                }
                            }
                        }
                    },
                )
            return httpx.Response(
                200,
                json={
                    "totalFound": 1,
                    "content": [
                        {
                            "id": "sr-99",
                            "name": "Backend Engineer",
                            "location": {"remote": True, "country": "ng"},
                            "department": {"label": "Engineering"},
                            "company": {"name": "GlobalPay"},
                        }
                    ],
                },
            )

        client = httpx.Client(transport=httpx.MockTransport(handler))
        http = BoundedHttpClient(max_retries=1, client=client, sleep_fn=lambda _: None)
        store = make_sqlite_store(":memory:")
        try:
            store.ensure_schema()
            src = SourceConfig(
                source_key="smartrecruiters:globalpay",
                adapter="smartrecruiters",
                board_token="GlobalPay",
            )
            pipe = JobfindrPipeline(
                settings=ETLSettings(enable_ats_discovery=False),
                store=store,
                http_client=http,
                sources=[src],
            )
            m1 = pipe.run()
            self.assertEqual(m1.new, 1)
            self.assertEqual(detail_calls, 1)

            # Day 2: unchanged summary -> ZERO detail HTTP calls!
            m2 = pipe.run()
            self.assertEqual(m2.unchanged, 1)
            self.assertEqual(detail_calls, 1)

            with store._session() as session:
                rev = session.scalars(select(JobRevisionORM)).one()
                self.assertIn("Build distributed Python services worldwide", rev.description_text)
        finally:
            store.close()
            client.close()

    # ------------------------------------------------------------------
    # P0-6: Expired-deadline job must NOT enter infinite daily reprocess/LLM loop
    # ------------------------------------------------------------------

    def test_expired_deadline_job_does_not_reprocess_or_call_llm_on_day2(self):
        env = RawJobEnvelope(
            source_key="greenhouse:expiredco",
            adapter="r2_static",
            source_record_id="exp-1",
            company_raw="ExpiredCo",
            title_raw="Generalist Specialist",
            location_raw="Remote",
            description_raw=(
                "We are looking for a motivated generalist specialist to join our distributed team "
                "and help coordinate internal initiatives across several departments every week."
            ),
            posting_url="https://boards.greenhouse.io/expiredco/jobs/exp-1",
            application_url="https://boards.greenhouse.io/expiredco/jobs/exp-1",
            application_deadline_raw="2020-01-01",
            raw_hash="fixed-expired-hash",
            raw_payload={"id": "exp-1"},
        )
        ADAPTER_REGISTRY["r2_static"] = _StaticAdapter([env])
        llm_calls = 0

        class _CountingLLM:
            enabled = True
            model_id = "test-model"
            budget = LLMBudgetTracker(10, 100, 100000)

            def extract_and_merge(self, record, missing_groups):
                nonlocal llm_calls
                llm_calls += 1
                return record

        store = make_sqlite_store(":memory:")
        try:
            store.ensure_schema()
            src = SourceConfig(source_key="greenhouse:expiredco", adapter="r2_static")
            pipe = JobfindrPipeline(
                settings=ETLSettings(enable_ats_discovery=False),
                store=store,
                llm_extractor=_CountingLLM(),
                sources=[src],
            )
            m1 = pipe.run()
            self.assertEqual(m1.new, 1)
            self.assertEqual(m1.closed, 1)
            # Expired-deadline job must NOT waste LLM tokens even on Day 1!
            self.assertEqual(llm_calls, 0)

            # Day 2: same raw_hash, still closed -> counted as unchanged, ZERO LLM calls, ZERO new revisions!
            m2 = pipe.run()
            self.assertEqual(m2.unchanged, 1)
            self.assertEqual(m2.changed, 0)
            self.assertEqual(m2.closed, 0)
            self.assertEqual(llm_calls, 0)

            with store._session() as session:
                job = session.scalars(select(JobORM)).one()
                self.assertEqual(job.active_state, "closed")
                self.assertEqual(len(session.scalars(select(JobRevisionORM)).all()), 1)
                self.assertEqual(len(session.scalars(select(RawCaptureORM)).all()), 1)
        finally:
            ADAPTER_REGISTRY.pop("r2_static", None)
            store.close()

    # ------------------------------------------------------------------
    # P0-8: Discovery company_hint isolation, lightweight probes & dead-slug memory
    # ------------------------------------------------------------------

    def test_discovery_description_link_does_not_corrupt_company_hint_and_dead_slugs_not_reprobed(self):
        direct = extract_ats_candidates_from_text(
            "https://jobs.lever.co/companya/11111111-1111-1111-1111-111111111111",
            company_hint="Company A",
            discovered_from="hn_algolia",
        )
        body = extract_ats_candidates_from_text(
            '<p>Our partner uses <a href="https://boards.greenhouse.io/partnerb">Partner B</a></p>',
            company_hint=None,
            discovered_from="hn_algolia",
        )
        cands = {c.source_key: c for c in (direct + body)}
        self.assertEqual(cands["lever:companya"].company_hint, "Company A")
        self.assertIsNone(cands["greenhouse:partnerb"].company_hint)

        probed_urls = []

        def handler(request: httpx.Request) -> httpx.Response:
            probed_urls.append(str(request.url))
            if "boards-api.greenhouse.io/v1/boards/partnerb/jobs?content=false" in str(request.url):
                return httpx.Response(200, json={"jobs": [{"id": 1}]})
            if "api.lever.co/v0/postings/companya" in str(request.url):
                return httpx.Response(404, text="Not found")
            return httpx.Response(404)

        client = httpx.Client(transport=httpx.MockTransport(handler))
        http = BoundedHttpClient(max_retries=1, client=client, sleep_fn=lambda _: None)
        store = make_sqlite_store(":memory:")
        try:
            store.ensure_schema()
            discover_and_persist_boards(list(cands.values()), store, http)
            self.assertEqual(len(probed_urls), 2)
            self.assertTrue(any("content=false" in u for u in probed_urls))

            with store._session() as session:
                partner = session.get(JobSourceORM, "greenhouse:partnerb")
                dead = session.get(JobSourceORM, "lever:companya")
                self.assertIsNotNone(partner)
                self.assertTrue(partner.enabled)
                self.assertNotEqual(partner.company_name, "Company A")
                self.assertIsNotNone(dead)
                self.assertFalse(dead.enabled)

            # Day 2: dead slug & promoted slug are already in ingestion.job_sources -> ZERO re-probes!
            discover_and_persist_boards(list(cands.values()), store, http)
            self.assertEqual(len(probed_urls), 2)
        finally:
            store.close()
            client.close()

    # ------------------------------------------------------------------
    # P0-5 & P0-3: Stale V0 suppression, advisory lock
    # ------------------------------------------------------------------

    def test_mark_stale_jobs_hides_expired_listings(self):
        env = RawJobEnvelope(
            source_key="greenhouse:staleco",
            adapter="r2_static",
            source_record_id="s-1",
            company_raw="StaleCo",
            title_raw="Backend Engineer",
            location_raw="Remote - Worldwide",
            description_raw="Build Python APIs globally.",
            posting_url="https://boards.greenhouse.io/staleco/jobs/s-1",
            application_url="https://boards.greenhouse.io/staleco/jobs/s-1",
            raw_hash="stale-h1",
            raw_payload={},
        )
        ADAPTER_REGISTRY["r2_static"] = _StaticAdapter([env])
        store = make_sqlite_store(":memory:")
        try:
            store.ensure_schema()
            src = SourceConfig(source_key="greenhouse:staleco", adapter="r2_static")
            JobfindrPipeline(
                settings=ETLSettings(enable_ats_discovery=False),
                store=store,
                sources=[src],
            ).run()

            # Backdate last_verified_at beyond 72h
            with store._session() as session:
                job = session.scalars(select(JobORM)).one()
                job.last_verified_at = utc_now() - timedelta(hours=100)
                session.commit()

            marked = store.mark_stale_jobs(72)
            self.assertEqual(marked, 1)

            with store._session() as session:
                job = session.scalars(select(JobORM)).one()
                self.assertEqual(job.active_state, "stale")
        finally:
            ADAPTER_REGISTRY.pop("r2_static", None)
            store.close()

    def test_pipeline_lock_blocks_concurrent_overlapping_run(self):
        store = make_sqlite_store(":memory:")
        try:
            store.ensure_schema()
            pipe = JobfindrPipeline(
                settings=ETLSettings(enable_ats_discovery=False),
                store=store,
                sources=[],
            )
            with store.pipeline_lock("jobfindr_etl_run") as acquired:
                self.assertTrue(acquired)
                with self.assertRaises(ConcurrentRunError):
                    pipe.run()
        finally:
            store.close()


    # ------------------------------------------------------------------
    # P1-3, intra-receipt dedupe, P1-2 retry accounting, P0-7 Alembic SQL order
    # ------------------------------------------------------------------

    def test_seed_config_sync_updates_enabled_and_max_pages(self):
        store = make_sqlite_store(":memory:")
        try:
            store.ensure_schema()
            s1 = SourceConfig(source_key="feed:remotive", adapter="remotive", source_kind="feed", enabled=True, max_pages=5)
            store.upsert_job_source(s1, discovered_from="seed_config", sync_config=True)
            s2 = SourceConfig(source_key="feed:remotive", adapter="remotive", source_kind="feed", enabled=False, max_pages=2)
            store.upsert_job_source(s2, discovered_from="seed_config", sync_config=True)
            self.assertEqual(store.list_enabled_job_sources(), [])
            with store._session() as session:
                row = session.get(JobSourceORM, "feed:remotive")
                self.assertEqual(row.max_pages, 2)
                self.assertFalse(row.enabled)
        finally:
            store.close()

    def test_intra_receipt_duplicate_envelopes_do_not_collide(self):
        env = RawJobEnvelope(
            source_key="feed:dup",
            adapter="r2_static",
            source_record_id="dup-1",
            company_raw="DupCo",
            title_raw="Software Engineer",
            location_raw="Worldwide",
            description_raw="Remote Python role worldwide.",
            posting_url="https://example.com/jobs/dup-1",
            application_url="https://example.com/jobs/dup-1",
            raw_hash="dup-hash",
            raw_payload={"id": "dup-1"},
        )
        ADAPTER_REGISTRY["r2_static"] = _StaticAdapter([env, env])
        store = make_sqlite_store(":memory:")
        try:
            store.ensure_schema()
            src = SourceConfig(source_key="feed:dup", adapter="r2_static", source_kind="feed")
            m = JobfindrPipeline(
                settings=ETLSettings(enable_ats_discovery=False),
                store=store,
                sources=[src],
            ).run()
            self.assertEqual(m.new, 1)
            self.assertEqual(m.unchanged, 1)
            self.assertEqual(m.quarantined, 0)
        finally:
            ADAPTER_REGISTRY.pop("r2_static", None)
            store.close()

    def test_pydantic_ai_retry_requests_counted_in_monthly_budget(self):
        attempts = 0

        def flaky_model(messages: list[ModelMessage], info: AgentInfo) -> ModelResponse:
            nonlocal attempts
            attempts += 1
            if attempts == 1:
                return ModelResponse(parts=[TextPart("not valid json")])
            return ModelResponse(
                parts=[
                    TextPart(
                        json.dumps(
                            {
                                "cat": "operations",
                                "fam": "business_ops",
                                "sk": [],
                                "req": [],
                                "res": [],
                                "ben": [],
                                "exp": "Middle",
                                "wm": "remote",
                                "cc": [],
                                "rg": ["africa"],
                                "ex": [],
                                "gl": False,
                                "vr": None,
                                "sp": None,
                                "rl": None,
                                "ev": [{"k": "rg", "q": "open across africa"}],
                            }
                        )
                    )
                ]
            )

        persisted = []
        budget = LLMBudgetTracker(
            max_calls_per_run=10,
            max_calls_per_month=100,
            max_tokens_per_run=100000,
            on_usage=lambda calls, tokens: (persisted.append(calls) or sum(persisted)),
        )
        adapter = PydanticAIJobExtractionAdapter(model=FunctionModel(flaky_model), budget=budget, retries=2)
        from jobfindr_etl.normalization import normalize_raw_job

        rec = normalize_raw_job(
            RawJobEnvelope(
                source_key="feed:test",
                adapter="remotive",
                company_raw="OpsCo",
                title_raw="Generalist",
                location_raw="Remote",
                description_raw="This role is open across Africa with flexible remote hours.",
                posting_url="https://example.com/j/1",
                application_url="https://example.com/j/1",
                raw_hash="h1",
            )
        )
        adapter.extract_and_merge(rec, ["occupation", "geography"])
        # Both initial invalid response + retry response must be counted (2 requests, not 1!)
        self.assertEqual(attempts, 2)
        self.assertEqual(budget.run_calls, 2)
        self.assertEqual(persisted, [2])

    def test_alembic_offline_postgres_sql_creates_schemas_before_alembic_version(self):
        repo_root = Path(__file__).resolve().parent.parent
        buf = io.StringIO()
        cfg = Config(str(repo_root / "alembic.ini"))
        cfg.set_main_option("script_location", str(repo_root / "alembic"))
        cfg.set_main_option("sqlalchemy.url", "postgresql+psycopg://user:pass@localhost:5432/jobfindr")
        with mock.patch.dict("os.environ", {"POSTGRES_URI": ""}):
            with redirect_stdout(buf):
                command.upgrade(cfg, "head", sql=True)
        sql_out = buf.getvalue()

        idx_schema = sql_out.find("CREATE SCHEMA IF NOT EXISTS ingestion")
        idx_ver = sql_out.find("CREATE TABLE ingestion.alembic_version")
        self.assertNotEqual(idx_schema, -1, "Missing CREATE SCHEMA IF NOT EXISTS ingestion")
        self.assertNotEqual(idx_ver, -1, "Missing CREATE TABLE ingestion.alembic_version")
        self.assertLess(idx_schema, idx_ver, "CREATE SCHEMA must precede CREATE TABLE ingestion.alembic_version")


if __name__ == "__main__":
    unittest.main()
