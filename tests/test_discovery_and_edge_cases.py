import os
import pathlib
import tempfile
import unittest
from datetime import datetime, timedelta, timezone

import httpx
from alembic import command
from alembic.config import Config
from sqlalchemy import func, select

from jobfindr_etl.adapters import BoundedHttpClient, get_adapter
from jobfindr_etl.config import ETLSettings
from jobfindr_etl.db.models import JobORM, JobSourceORM
from jobfindr_etl.discovery import extract_ats_candidates_from_text, verify_ats_board_candidate
from jobfindr_etl.liveness import is_deadline_passed
from jobfindr_etl.pipeline import JobfindrPipeline
from jobfindr_etl.schemas import RawJobEnvelope, SourceConfig
from jobfindr_etl.store import make_sqlite_store


class TestDiscoveryAlembicAndEdgeCases(unittest.TestCase):
    def test_alembic_upgrade_and_downgrade_explicit_ddl_on_sqlite(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            db_file = pathlib.Path(tmpdir) / "alembic_test.sqlite"
            ini_path = pathlib.Path(__file__).resolve().parent.parent / "alembic.ini"
            cfg = Config(str(ini_path))
            cfg.set_main_option("script_location", str(ini_path.parent / "alembic"))

            prev = os.environ.get("POSTGRES_URI")
            os.environ["POSTGRES_URI"] = f"sqlite:///{db_file.as_posix()}"
            try:
                command.upgrade(cfg, "head")
                # Verify store can immediately run against Alembic-migrated DB WITHOUT ensure_schema()!
                store = make_sqlite_store(str(db_file))
                try:
                    run_id = store.start_run("test", "daily")
                    self.assertTrue(run_id)
                finally:
                    store.close()
                command.downgrade(cfg, "base")
            finally:
                if prev is None:
                    os.environ.pop("POSTGRES_URI", None)
                else:
                    os.environ["POSTGRES_URI"] = prev

    def test_ats_discovery_extracts_and_promotes_only_live_verified_boards(self):
        text = (
            "Apply at https://boards.greenhouse.io/livecorp/jobs/123 or "
            "https://jobs.lever.co/deadcorp/abc-12345678 or "
            "https://jobs.ashbyhq.com/emptycorp/def-12345678"
        )
        cands = extract_ats_candidates_from_text(text, company_hint="LiveCorp", discovered_from="feed:remotive")
        self.assertEqual({c.source_key for c in cands}, {"greenhouse:livecorp", "lever:deadcorp", "ashby:emptycorp"})

        def handler(request: httpx.Request) -> httpx.Response:
            url = str(request.url)
            if "boards-api.greenhouse.io/v1/boards/livecorp" in url:
                return httpx.Response(
                    200,
                    json={
                        "jobs": [
                            {
                                "id": 1,
                                "title": "Engineer",
                                "absolute_url": "https://boards.greenhouse.io/livecorp/jobs/1",
                                "location": {"name": "Remote - EMEA"},
                                "content": "<p>Remote EMEA role</p>",
                            }
                        ]
                    },
                )
            if "api.lever.co/v0/postings/deadcorp" in url:
                return httpx.Response(404, text="Not Found")
            if "api.ashbyhq.com/posting-api/job-board/emptycorp" in url:
                return httpx.Response(200, json={"jobs": []})
            return httpx.Response(404)

        mock_client = httpx.Client(transport=httpx.MockTransport(handler))
        http = BoundedHttpClient(max_retries=1, client=mock_client, sleep_fn=lambda _: None)
        try:
            by_key = {c.source_key: c for c in cands}
            promoted = verify_ats_board_candidate(by_key["greenhouse:livecorp"], http)
            self.assertIsNotNone(promoted)
            self.assertEqual(promoted.source_key, "greenhouse:livecorp")
            # 404 board and 0-job board MUST NOT be promoted!
            self.assertIsNone(verify_ats_board_candidate(by_key["lever:deadcorp"], http))
            self.assertIsNone(verify_ats_board_candidate(by_key["ashby:emptycorp"], http))
        finally:
            mock_client.close()

    def test_himalayas_empty_location_stays_unknown_and_jobicy_keeps_full_html(self):
        def handler(request: httpx.Request) -> httpx.Response:
            url = str(request.url)
            if "himalayas.app" in url:
                return httpx.Response(
                    200,
                    json={
                        "jobs": [
                            {
                                "guid": "https://himalayas.app/jobs/1",
                                "applicationLink": "https://himalayas.app/jobs/1/apply",
                                "title": "Operations Coordinator",
                                "companyName": "OpsCo",
                                "locationRestrictions": [],
                                "excerpt": "Short excerpt.",
                                "description": "<p>Full detailed job description mentioning remote work in Germany only.</p>",
                            }
                        ]
                    },
                )
            if "jobicy.com" in url:
                return httpx.Response(
                    200,
                    json={
                        "jobs": [
                            {
                                "id": 7,
                                "url": "https://jobicy.com/jobs/7",
                                "jobTitle": "Support Specialist",
                                "companyName": "HelpCo",
                                "jobGeo": "EMEA",
                                "jobExcerpt": "Tiny snippet.",
                                "jobDescription": "<p>Full HTML description with Python, Zendesk, and visa sponsorship available.</p>",
                            }
                        ]
                    },
                )
            return httpx.Response(404)

        mock_client = httpx.Client(transport=httpx.MockTransport(handler))
        http = BoundedHttpClient(max_retries=1, client=mock_client, sleep_fn=lambda _: None)
        try:
            r_h = get_adapter("himalayas").fetch(
                SourceConfig(source_key="feed:him", adapter="himalayas", source_kind="feed", is_aggregator=True), http
            )
            # Empty locationRestrictions must be None, NOT fabricated "Worldwide"!
            self.assertIsNone(r_h.records[0].location_raw)
            self.assertEqual(r_h.records[0].description_raw, "")
            self.assertIn("Germany only", r_h.records[0].description_html)

            r_j = get_adapter("jobicy").fetch(
                SourceConfig(source_key="feed:jobicy", adapter="jobicy", source_kind="feed", is_aggregator=True), http
            )
            self.assertEqual(r_j.records[0].description_raw, "")
            self.assertIn("Zendesk", r_j.records[0].description_html)
        finally:
            mock_client.close()

    def test_arbeitnow_rejects_ssrf_next_link_and_marks_partial(self):
        def handler(request: httpx.Request) -> httpx.Response:
            return httpx.Response(
                200,
                json={
                    "data": [
                        {
                            "slug": "j1",
                            "url": "https://www.arbeitnow.com/view/j1",
                            "title": "Engineer",
                            "company_name": "EuroCo",
                            "remote": True,
                            "location": "Berlin",
                            "description": "<p>Hello</p>",
                        }
                    ],
                    "links": {"next": "http://169.254.169.254/latest/meta-data/"},
                },
            )

        mock_client = httpx.Client(transport=httpx.MockTransport(handler))
        http = BoundedHttpClient(max_retries=1, client=mock_client, sleep_fn=lambda _: None)
        try:
            receipt = get_adapter("arbeitnow").fetch(
                SourceConfig(source_key="feed:arb", adapter="arbeitnow", source_kind="feed", is_aggregator=True, max_pages=3),
                http,
            )
            self.assertEqual(receipt.status, "partial")
            self.assertFalse(receipt.is_complete_snapshot)
            self.assertEqual(receipt.error_class, "UnsafeRedirectOrUrlError")
        finally:
            mock_client.close()

    def test_date_only_deadline_uses_end_of_day_and_no_fabricated_v0_fields(self):
        noon = datetime(2026, 12, 15, 12, 0, 0, tzinfo=timezone.utc)
        self.assertFalse(is_deadline_passed("2026-12-15", now=noon))
        self.assertTrue(is_deadline_passed("2026-12-14", now=noon))

        from jobfindr_etl.normalization import normalize_raw_job

        rec = normalize_raw_job(
            RawJobEnvelope(
                source_key="greenhouse:acme",
                adapter="greenhouse",
                source_record_id="1",
                company_raw="Acme",
                title_raw="Accountant",
                location_raw="Remote - Worldwide",
                description_raw="Manage books remotely worldwide.",
                posting_url="https://boards.greenhouse.io/acme/jobs/1",
                application_url="https://boards.greenhouse.io/acme/jobs/1",
                raw_hash="h1",
            )
        )
        # Never fabricate industry or commitment_type when unknown!
        self.assertIsNone(rec.company_industry)
        self.assertIsNone(rec.commitment_type)

    def test_mark_stale_jobs_and_zero_job_board_does_not_wipe_open_jobs(self):
        store = make_sqlite_store(":memory:")
        store.ensure_schema()
        try:
            source = SourceConfig(source_key="greenhouse:acme", adapter="greenhouse", board_token="acme")
            # Seed one open job via mock pipeline
            def ok_handler(request: httpx.Request) -> httpx.Response:
                return httpx.Response(
                    200,
                    json={
                        "jobs": [
                            {
                                "id": 1,
                                "title": "Backend Engineer",
                                "absolute_url": "https://boards.greenhouse.io/acme/jobs/1",
                                "location": {"name": "Remote - Worldwide"},
                                "content": "<p>Work from anywhere.</p>",
                            }
                        ]
                    },
                )

            with httpx.Client(transport=httpx.MockTransport(ok_handler)) as c1:
                JobfindrPipeline(
                    ETLSettings(enable_ats_discovery=False, missing_runs_before_close=1),
                    store,
                    http_client=BoundedHttpClient(max_retries=1, client=c1, sleep_fn=lambda _: None),
                    sources=[source],
                ).run()

            # Now upstream returns suspicious 200 OK with empty jobs: [] -> MUST NOT wipe out active jobs!
            with httpx.Client(transport=httpx.MockTransport(lambda r: httpx.Response(200, json={"jobs": []}))) as c2:
                m_empty = JobfindrPipeline(
                    ETLSettings(enable_ats_discovery=False, missing_runs_before_close=1),
                    store,
                    http_client=BoundedHttpClient(max_retries=1, client=c2, sleep_fn=lambda _: None),
                    sources=[source],
                ).run()
            self.assertEqual(m_empty.closed, 0)

            # Force last_verified_at older than 72h and verify mark_stale_jobs transitions open -> stale
            with store._session() as session:
                job = session.scalars(select(JobORM)).first()
                assert job is not None
                job.last_verified_at = datetime.now(timezone.utc) - timedelta(hours=100)
                session.commit()

            marked = store.mark_stale_jobs(72)
            self.assertEqual(marked, 1)
            with store._session() as session:
                state = session.scalar(select(JobORM.active_state))
            self.assertEqual(state, "stale")
        finally:
            store.close()


if __name__ == "__main__":
    unittest.main()
