import json
import unittest

import httpx
from sqlalchemy import select

from jobfindr_etl.adapters import BoundedHttpClient, get_adapter
from jobfindr_etl.config import ETLSettings
from jobfindr_etl.db.models import JobRevisionORM
from jobfindr_etl.pipeline import JobfindrPipeline
from jobfindr_etl.schemas import SourceConfig
from jobfindr_etl.store import make_sqlite_store


class TestAdaptersAndPipelineE2E(unittest.TestCase):
    def test_direct_ats_and_feed_adapters_with_mock_transport(self):
        def handler(request: httpx.Request) -> httpx.Response:
            url = str(request.url)
            if "boards-api.greenhouse.io" in url:
                return httpx.Response(
                    200,
                    json={
                        "jobs": [
                            {
                                "id": 501,
                                "title": "Senior Backend Engineer",
                                "absolute_url": "https://boards.greenhouse.io/gitlab/jobs/501",
                                "location": {"name": "Remote - EMEA"},
                                "departments": [{"name": "Engineering"}],
                                "content": "&lt;p&gt;Build Python APIs remotely across EMEA.&lt;/p&gt;",
                                "updated_at": "2026-12-12T10:00:00Z",
                            }
                        ]
                    },
                )
            if "api.lever.co" in url:
                if "skip=0" in url:
                    return httpx.Response(
                        200,
                        json=[
                            {
                                "id": "lev-1",
                                "text": "Account Executive",
                                "hostedUrl": "https://jobs.lever.co/paystack/lev-1",
                                "applyUrl": "https://jobs.lever.co/paystack/lev-1/apply",
                                "categories": {"location": "Lagos, Nigeria", "commitment": "Full-time", "department": "Sales"},
                                "workplaceType": "remote",
                                "descriptionPlain": "Drive B2B merchant growth across Nigeria.",
                                "createdAt": 1765500000000,
                            }
                        ],
                    )
                return httpx.Response(200, json=[])
            if "api.ashbyhq.com" in url:
                return httpx.Response(
                    200,
                    json={
                        "jobs": [
                            {
                                "id": "ash-1",
                                "title": "Global Payroll Specialist",
                                "jobUrl": "https://jobs.ashbyhq.com/deel/ash-1",
                                "applyUrl": "https://jobs.ashbyhq.com/deel/ash-1/application",
                                "location": "Worldwide",
                                "isRemote": True,
                                "department": "Finance",
                                "employmentType": "FullTime",
                                "descriptionPlain": "Manage payroll operations globally from anywhere.",
                            }
                        ]
                    },
                )
            if "remotive.com" in url:
                return httpx.Response(
                    200,
                    json={
                        "jobs": [
                            {
                                "id": 9001,
                                "url": "https://remotive.com/remote-jobs/support/9001",
                                "title": "Customer Support Lead",
                                "company_name": "RemoteCo",
                                "category": "Customer Service",
                                "job_type": "full_time",
                                "candidate_required_location": "Worldwide",
                                "salary": "$55,000 - $70,000",
                                "description": "<p>Lead remote support team worldwide.</p>",
                            }
                        ]
                    },
                )
            if "jobicy.com" in url:
                return httpx.Response(503, text="Upstream outage")
            return httpx.Response(404, text="Not found")

        mock_client = httpx.Client(transport=httpx.MockTransport(handler))
        http = BoundedHttpClient(max_retries=1, client=mock_client, sleep_fn=lambda _: None)

        sources = [
            SourceConfig(source_key="greenhouse:gitlab", adapter="greenhouse", board_token="gitlab", company_name="GitLab"),
            SourceConfig(source_key="lever:paystack", adapter="lever", board_token="paystack", company_name="Paystack"),
            SourceConfig(source_key="ashby:deel", adapter="ashby", board_token="deel", company_name="Deel"),
            SourceConfig(source_key="feed:remotive", adapter="remotive", source_kind="feed", is_aggregator=True),
            SourceConfig(source_key="feed:jobicy", adapter="jobicy", source_kind="feed", is_aggregator=True),
        ]

        store = make_sqlite_store(":memory:")
        try:
            store.ensure_schema()
            pipeline = JobfindrPipeline(
                settings=ETLSettings(enable_ats_discovery=False),
                store=store,
                http_client=http,
                sources=sources,
            )
            metrics = pipeline.run()

            # 4 healthy sources succeed, 1 failing source (jobicy 503) is isolated -> partial_failure
            self.assertEqual(metrics.status, "partial_failure")
            self.assertEqual(metrics.sources_complete, 4)
            self.assertEqual(metrics.sources_failed, 1)
            self.assertEqual(metrics.new, 4)
            self.assertEqual(metrics.quarantined, 0)

            # Verify both tech and non-tech global occupations were stored via SQLAlchemy ORM
            with store._session() as session:
                cats = set(session.scalars(select(JobRevisionORM.occupation_category)).all())
            self.assertIn("technology", cats)
            self.assertIn("sales", cats)
            self.assertIn("finance", cats)
            self.assertIn("customer_support", cats)
        finally:
            store.close()
            mock_client.close()

    def test_lever_page_2_failure_marks_receipt_partial_not_complete(self):
        def handler(request: httpx.Request) -> httpx.Response:
            if "skip=0" in str(request.url):
                return httpx.Response(
                    200,
                    json=[
                        {
                            "id": f"lev-{i}",
                            "text": f"Role {i}",
                            "hostedUrl": f"https://jobs.lever.co/acme/lev-{i}",
                            "categories": {"location": "Remote - Africa"},
                            "descriptionPlain": "Remote Africa role",
                        }
                        for i in range(100)
                    ],
                )
            return httpx.Response(500, text="Server error on page 2")

        mock_client = httpx.Client(transport=httpx.MockTransport(handler))
        http = BoundedHttpClient(max_retries=1, client=mock_client, sleep_fn=lambda _: None)
        adapter = get_adapter("lever")
        src = SourceConfig(source_key="lever:acme", adapter="lever", board_token="acme", max_pages=3)
        receipt = adapter.fetch(src, http, max_jobs=250)
        mock_client.close()

        # Page 1 records preserved, status marked partial, and snapshot marked INCOMPLETE so expiry will NOT fire!
        self.assertEqual(receipt.fetched_count, 100)
        self.assertEqual(receipt.status, "partial")
        self.assertFalse(receipt.is_complete_snapshot)
        self.assertEqual(receipt.http_status, 500)

    def test_workable_smartrecruiters_himalayas_arbeitnow_adapters(self):
        def handler(request: httpx.Request) -> httpx.Response:
            url = str(request.url)
            if "apply.workable.com" in url:
                return httpx.Response(
                    200,
                    json={
                        "name": "Moniepoint",
                        "jobs": [
                            {
                                "shortcode": "MP123",
                                "title": "Frontend Engineer",
                                "url": "https://apply.workable.com/moniepoint/j/MP123/",
                                "telecommuting": True,
                                "country": "Nigeria",
                                "department": "Engineering",
                                "description": "<p>Build React apps from Nigeria.</p>",
                            }
                        ],
                    },
                )
            if "api.smartrecruiters.com" in url:
                if "/postings/sr-1" in url:
                    return httpx.Response(
                        200,
                        json={
                            "jobAd": {
                                "sections": {
                                    "jobDescription": {
                                        "title": "Job Description",
                                        "text": "<p>Full SmartRecruiters description for Operations Analyst.</p>",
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
                                "id": "sr-1",
                                "name": "Operations Analyst",
                                "location": {"remote": True, "country": "gb"},
                                "department": {"label": "Operations"},
                                "company": {"name": "Wise"},
                            }
                        ],
                    },
                )
            if "himalayas.app" in url:
                return httpx.Response(
                    200,
                    json={
                        "jobs": [
                            {
                                "guid": "https://himalayas.app/companies/x/jobs/1",
                                "applicationLink": "https://himalayas.app/companies/x/jobs/1/apply",
                                "title": "Virtual Assistant",
                                "companyName": "OpsDesk",
                                "locationRestrictions": ["Africa"],
                                "categories": ["Operations"],
                                "description": "<p>Support remote founders.</p>",
                            }
                        ]
                    },
                )
            if "arbeitnow.com" in url:
                return httpx.Response(
                    200,
                    json={
                        "data": [
                            {
                                "slug": "dev-1",
                                "url": "https://www.arbeitnow.com/view/dev-1",
                                "title": "DevOps Engineer",
                                "company_name": "EuroCloud",
                                "remote": True,
                                "location": "Berlin, Germany",
                                "description": "<p>Manage Kubernetes clusters.</p>",
                                "tags": ["Kubernetes", "AWS"],
                            }
                        ],
                        "links": {"next": None},
                    },
                )
            return httpx.Response(404)

        mock_client = httpx.Client(transport=httpx.MockTransport(handler))
        http = BoundedHttpClient(max_retries=1, client=mock_client, sleep_fn=lambda _: None)
        try:
            r_w = get_adapter("workable").fetch(SourceConfig(source_key="workable:mp", adapter="workable", board_token="moniepoint"), http)
            r_sr = get_adapter("smartrecruiters").fetch(SourceConfig(source_key="sr:wise", adapter="smartrecruiters", board_token="Wise"), http)
            r_h = get_adapter("himalayas").fetch(SourceConfig(source_key="feed:him", adapter="himalayas", source_kind="feed", is_aggregator=True), http)
            r_a = get_adapter("arbeitnow").fetch(SourceConfig(source_key="feed:arb", adapter="arbeitnow", source_kind="feed", is_aggregator=True), http)
            self.assertTrue(r_w.is_complete_snapshot and r_w.fetched_count == 1)
            self.assertTrue(r_sr.is_complete_snapshot and r_sr.fetched_count == 1)
            self.assertTrue(not r_h.is_complete_snapshot and r_h.fetched_count == 1 and r_h.records[0].is_aggregator)
            self.assertTrue(r_a.is_complete_snapshot and r_a.fetched_count == 1 and r_a.records[0].is_aggregator)
        finally:
            mock_client.close()

    def test_safe_config_summary_never_leaks_secrets(self):
        settings = ETLSettings(
            canonical_db_url="postgresql://user:supersecret@host/db",
        )
        summary_str = json.dumps(settings.safe_summary())
        self.assertNotIn("supersecret", summary_str)

    def test_max_jobs_cap_succeeds_without_false_partial_failure_or_false_closure(self):
        def handler(request: httpx.Request) -> httpx.Response:
            return httpx.Response(
                200,
                json={
                    "jobs": [
                        {
                            "id": i,
                            "title": f"Engineer {i}",
                            "absolute_url": f"https://boards.greenhouse.io/bigco/jobs/{i}",
                            "location": {"name": "Remote - Worldwide"},
                            "content": "<p>Work from anywhere.</p>",
                        }
                        for i in range(10)
                    ]
                },
            )

        client = httpx.Client(transport=httpx.MockTransport(handler))
        http = BoundedHttpClient(max_retries=1, client=client, sleep_fn=lambda _: None)
        store = make_sqlite_store(":memory:")
        try:
            store.ensure_schema()
            src = SourceConfig(source_key="greenhouse:bigco", adapter="greenhouse", board_token="bigco")
            # Run 1: fetch all 10 jobs
            m_full = JobfindrPipeline(
                ETLSettings(enable_ats_discovery=False, max_jobs_per_source=50, missing_runs_before_close=1),
                store,
                http_client=http,
                sources=[src],
            ).run()
            self.assertEqual(m_full.status, "succeeded")
            self.assertEqual(m_full.new, 10)

            # Run 2: debug cap max_jobs_per_source=3 -> must report "succeeded" (no error!) and close 0 jobs!
            m_capped = JobfindrPipeline(
                ETLSettings(enable_ats_discovery=False, max_jobs_per_source=3, missing_runs_before_close=1),
                store,
                http_client=http,
                sources=[src],
            ).run()
            self.assertEqual(m_capped.status, "succeeded")
            self.assertEqual(m_capped.sources_partial, 1)
            self.assertEqual(m_capped.closed, 0)
        finally:
            store.close()
            client.close()


if __name__ == "__main__":
    unittest.main()
