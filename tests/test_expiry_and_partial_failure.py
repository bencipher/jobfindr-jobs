import unittest
from unittest.mock import patch

import httpx
from sqlalchemy import func, select

from jobfindr_etl.adapters.base import SourceAdapter
from jobfindr_etl.config import ETLSettings
from jobfindr_etl.db.models import JobORM, JobRevisionORM
from jobfindr_etl.liveness import check_url_liveness
from jobfindr_etl.pipeline import JobfindrPipeline
from jobfindr_etl.schemas import ActiveState, FetchReceipt, RawJobEnvelope, SourceConfig
from jobfindr_etl.store import make_sqlite_store


class _SeqAdapter(SourceAdapter):
    adapter_name = "seq"

    def __init__(self, receipt):
        self.receipt = receipt

    def fetch(self, source, http, max_jobs=500):
        return self.receipt


def _job(job_id: str, title: str, **extra) -> RawJobEnvelope:
    base = {
        "source_key": "greenhouse:acme",
        "adapter": "greenhouse",
        "source_record_id": job_id,
        "company_raw": "Acme",
        "title_raw": title,
        "location_raw": "Remote - Worldwide",
        "description_raw": f"Work from anywhere as {title}. Full-time remote role.",
        "posting_url": f"https://boards.greenhouse.io/acme/jobs/{job_id}",
        "application_url": f"https://boards.greenhouse.io/acme/jobs/{job_id}",
        "raw_hash": f"hash-{job_id}",
    }
    base.update(extra)
    return RawJobEnvelope(**base)


class TestConservativeExpiryAndPartialFailures(unittest.TestCase):
    def setUp(self):
        self.store = make_sqlite_store(":memory:")
        self.store.ensure_schema()

    def tearDown(self):
        self.store.close()

    def test_partial_or_failed_fetch_never_closes_last_known_good_jobs(self):
        source = SourceConfig(source_key="greenhouse:acme", adapter="greenhouse", board_token="acme")
        settings = ETLSettings(missing_runs_before_close=2)

        r1 = FetchReceipt(
            source_key="greenhouse:acme",
            source_kind="ats",
            status="complete",
            is_complete_snapshot=True,
            records=[_job("1", "Backend Engineer"), _job("2", "Customer Support Specialist")],
            fetched_count=2,
        )
        with patch("jobfindr_etl.pipeline.get_adapter", return_value=_SeqAdapter(r1)):
            JobfindrPipeline(settings, self.store, sources=[source]).run()

        r_fail = FetchReceipt(
            source_key="greenhouse:acme",
            source_kind="ats",
            status="failed",
            is_complete_snapshot=False,
            records=[],
            fetched_count=0,
            http_status=503,
            error_class="HTTPStatusError",
        )
        with patch("jobfindr_etl.pipeline.get_adapter", return_value=_SeqAdapter(r_fail)):
            m_fail = JobfindrPipeline(settings, self.store, sources=[source]).run()
            self.assertEqual(m_fail.closed, 0)

        r_partial = FetchReceipt(
            source_key="greenhouse:acme",
            source_kind="ats",
            status="partial",
            is_complete_snapshot=False,
            truncated=True,
            records=[_job("1", "Backend Engineer")],
            fetched_count=1,
        )
        with patch("jobfindr_etl.pipeline.get_adapter", return_value=_SeqAdapter(r_partial)):
            m_part = JobfindrPipeline(settings, self.store, sources=[source]).run()
            self.assertEqual(m_part.closed, 0)

        with self.store._session() as session:
            open_count = session.scalar(select(func.count(JobORM.id)).where(JobORM.active_state == "open"))
        self.assertEqual(open_count, 2)

        r_miss1 = FetchReceipt(
            source_key="greenhouse:acme",
            source_kind="ats",
            status="complete",
            is_complete_snapshot=True,
            records=[_job("1", "Backend Engineer")],
            fetched_count=1,
        )
        with patch("jobfindr_etl.pipeline.get_adapter", return_value=_SeqAdapter(r_miss1)):
            m_miss1 = JobfindrPipeline(settings, self.store, sources=[source]).run()
            self.assertEqual(m_miss1.closed, 0)

        with patch("jobfindr_etl.pipeline.get_adapter", return_value=_SeqAdapter(r_miss1)):
            m_miss2 = JobfindrPipeline(settings, self.store, sources=[source]).run()
            self.assertEqual(m_miss2.closed, 1)

        with self.store._session() as session:
            rows = session.execute(
                select(JobRevisionORM.title, JobORM.active_state).join(
                    JobORM, JobORM.current_revision_id == JobRevisionORM.revision_id
                )
            ).all()
            states = {title: st for title, st in rows}
        self.assertEqual(states["Backend Engineer"], "open")
        self.assertEqual(states["Customer Support Specialist"], "closed")

        # Reappearance with the same fingerprint must reopen an absent listing.
        from jobfindr_etl.db.models import RawCaptureORM
        with patch("jobfindr_etl.pipeline.get_adapter", return_value=_SeqAdapter(r1)):
            JobfindrPipeline(settings, self.store, sources=[source]).run()
        with self.store._session() as session:
            self.assertEqual(session.scalar(select(func.count()).select_from(RawCaptureORM)), 2)
            self.assertEqual(session.scalar(select(func.count()).select_from(JobORM)
                                            .where(JobORM.active_state == "open")), 2)

    def test_authoritative_past_deadline_closes_immediately(self):
        source = SourceConfig(source_key="greenhouse:acme", adapter="greenhouse", board_token="acme")
        expired = _job("99", "Expired Role", application_deadline_raw="2020-01-01T00:00:00Z")
        r = FetchReceipt(
            source_key="greenhouse:acme",
            source_kind="ats",
            status="complete",
            is_complete_snapshot=True,
            records=[expired],
            fetched_count=1,
        )
        with patch("jobfindr_etl.pipeline.get_adapter", return_value=_SeqAdapter(r)):
            metrics = JobfindrPipeline(ETLSettings(), self.store, sources=[source]).run()
        self.assertEqual(metrics.closed, 1)
        with self.store._session() as session:
            state = session.scalar(select(JobORM.active_state))
        self.assertEqual(state, "closed")

    def test_conservative_url_liveness_outcomes(self):
        def handler(request: httpx.Request) -> httpx.Response:
            path = request.url.path
            if path == "/open":
                return httpx.Response(200, text="<html><head><title>Senior Engineer - Acme</title></head></html>")
            if path == "/gone":
                return httpx.Response(404, text="Not found")
            if path == "/closed-banner":
                return httpx.Response(200, text="<html><body>Sorry, this job is no longer available.</body></html>")
            if path == "/spa-shell":
                return httpx.Response(200, text="<html><head><title></title></head><body><div id='root'></div></body></html>")
            if path == "/rate-limited":
                return httpx.Response(429, text="Too many requests")
            return httpx.Response(503, text="Service unavailable")

        with httpx.Client(transport=httpx.MockTransport(handler)) as client:
            self.assertEqual(check_url_liveness("https://ex.com/open", "Senior Engineer", client=client).state, ActiveState.OPEN)
            self.assertEqual(check_url_liveness("https://ex.com/gone", "Senior Engineer", client=client).state, ActiveState.CLOSED)
            self.assertEqual(check_url_liveness("https://ex.com/closed-banner", "Senior Engineer", client=client).state, ActiveState.CLOSED)
            self.assertEqual(check_url_liveness("https://ex.com/spa-shell", "Senior Engineer", client=client).state, ActiveState.UNCERTAIN)
            self.assertEqual(check_url_liveness("https://ex.com/rate-limited", "Senior Engineer", client=client).state, ActiveState.VERIFICATION_FAILED)
            self.assertEqual(check_url_liveness("https://ex.com/err", "Senior Engineer", client=client).state, ActiveState.VERIFICATION_FAILED)


if __name__ == "__main__":
    unittest.main()
