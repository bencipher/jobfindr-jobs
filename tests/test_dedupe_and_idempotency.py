import unittest
from unittest.mock import patch

from sqlalchemy import func, select

from jobfindr_etl.adapters.base import SourceAdapter
from jobfindr_etl.config import ETLSettings
from jobfindr_etl.db.models import CompanyORM, JobRevisionORM
from jobfindr_etl.pipeline import JobfindrPipeline
from jobfindr_etl.schemas import FetchReceipt, RawJobEnvelope, SourceConfig
from jobfindr_etl.store import make_sqlite_store


class _StaticAdapter(SourceAdapter):
    adapter_name = "static"

    def __init__(self, receipts_by_source):
        self.receipts_by_source = receipts_by_source

    def fetch(self, source, http, max_jobs=500):
        return self.receipts_by_source[source.source_key]


class TestDedupeAndIdempotency(unittest.TestCase):
    def setUp(self):
        self.store = make_sqlite_store(":memory:")
        self.store.ensure_schema()

    def tearDown(self):
        self.store.close()

    def test_unchanged_rerun_skips_revisions_changed_creates_new_revision(self):
        env_v1 = RawJobEnvelope(
            source_key="greenhouse:acme",
            adapter="greenhouse",
            source_record_id="job-1",
            company_raw="Acme",
            company_website_raw="https://acme.io",
            title_raw="Senior Python Engineer",
            location_raw="Remote - Worldwide",
            description_raw="Work from anywhere building APIs with Python and PostgreSQL for 5+ years.",
            posting_url="https://boards.greenhouse.io/acme/jobs/1",
            application_url="https://boards.greenhouse.io/acme/jobs/1",
            raw_hash="raw-v1",
            is_aggregator=False,
            verified_on_ats=True,
        )
        source = SourceConfig(source_key="greenhouse:acme", adapter="greenhouse", board_token="acme")
        settings = ETLSettings()

        receipt_v1 = FetchReceipt(
            source_key="greenhouse:acme",
            source_kind="ats",
            status="complete",
            is_complete_snapshot=True,
            records=[env_v1],
            fetched_count=1,
        )
        with patch("jobfindr_etl.pipeline.get_adapter", return_value=_StaticAdapter({"greenhouse:acme": receipt_v1})):
            m1 = JobfindrPipeline(settings, self.store, sources=[source]).run()
            self.assertEqual(m1.new, 1)
            self.assertEqual(m1.unchanged, 0)

            m2 = JobfindrPipeline(settings, self.store, sources=[source]).run()
            self.assertEqual(m2.new, 0)
            self.assertEqual(m2.changed, 0)
            self.assertEqual(m2.unchanged, 1)

        env_v2 = env_v1.model_copy(
            update={"salary_raw": "$120,000 - $150,000 / year", "raw_hash": "raw-v2"}
        )
        receipt_v2 = FetchReceipt(
            source_key="greenhouse:acme",
            source_kind="ats",
            status="complete",
            is_complete_snapshot=True,
            records=[env_v2],
            fetched_count=1,
        )
        with patch("jobfindr_etl.pipeline.get_adapter", return_value=_StaticAdapter({"greenhouse:acme": receipt_v2})):
            m3 = JobfindrPipeline(settings, self.store, sources=[source]).run()
            self.assertEqual(m3.changed, 1)

        with self.store._session() as session:
            rev_count = session.scalar(select(func.count(JobRevisionORM.revision_id)))
        self.assertEqual(rev_count, 2)

    def test_cross_source_duplicate_candidate_recorded_without_false_aggregator_merge(self):
        gh_env = RawJobEnvelope(
            source_key="greenhouse:acme",
            adapter="greenhouse",
            source_record_id="gh-1",
            company_raw="Acme Inc",
            company_website_raw="https://acme.io",
            title_raw="Product Designer",
            location_raw="Remote - EMEA",
            description_raw="Design intuitive interfaces in Figma across EMEA.",
            posting_url="https://boards.greenhouse.io/acme/jobs/1",
            application_url="https://boards.greenhouse.io/acme/jobs/1",
            raw_hash="gh-h1",
            is_aggregator=False,
            verified_on_ats=True,
        )
        agg_same = RawJobEnvelope(
            source_key="feed:remotive",
            adapter="remotive",
            source_record_id="rem-1",
            company_raw="Acme",
            title_raw="Product Designer",
            location_raw="Remote - EMEA",
            description_raw="Design intuitive interfaces in Figma across EMEA.",
            posting_url="https://remotive.com/remote-jobs/rem-1",
            application_url="https://remotive.com/remote-jobs/rem-1",
            raw_hash="rem-h1",
            is_aggregator=True,
            verified_on_ats=False,
        )
        agg_diff_company = RawJobEnvelope(
            source_key="feed:remotive",
            adapter="remotive",
            source_record_id="rem-2",
            company_raw="Beta Labs",
            title_raw="Product Designer",
            location_raw="Remote - EMEA",
            description_raw="Design mobile workflows for Beta Labs across EMEA.",
            posting_url="https://remotive.com/remote-jobs/rem-2",
            application_url="https://remotive.com/remote-jobs/rem-2",
            raw_hash="rem-h2",
            is_aggregator=True,
            verified_on_ats=False,
        )

        sources = [
            SourceConfig(source_key="greenhouse:acme", adapter="greenhouse", board_token="acme"),
            SourceConfig(source_key="feed:remotive", adapter="remotive", source_kind="feed", is_aggregator=True),
        ]
        receipts = {
            "greenhouse:acme": FetchReceipt(
                source_key="greenhouse:acme",
                source_kind="ats",
                status="complete",
                is_complete_snapshot=True,
                records=[gh_env],
                fetched_count=1,
            ),
            "feed:remotive": FetchReceipt(
                source_key="feed:remotive",
                source_kind="feed",
                status="complete",
                is_complete_snapshot=True,
                records=[agg_same, agg_diff_company],
                fetched_count=2,
            ),
        }

        with patch("jobfindr_etl.pipeline.get_adapter", return_value=_StaticAdapter(receipts)):
            metrics = JobfindrPipeline(ETLSettings(), self.store, sources=sources).run()

        self.assertEqual(metrics.new, 3)
        self.assertEqual(metrics.duplicate_candidates, 1)
        with self.store._session() as session:
            companies = session.scalars(select(CompanyORM)).all()
        self.assertEqual(len(companies), 3)
        self.assertIn("merge_candidate", {c.merge_state for c in companies})


if __name__ == "__main__":
    unittest.main()
