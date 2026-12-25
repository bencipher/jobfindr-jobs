"""Canonical PostgreSQL-only V0 storage and configuration regressions."""
import os
import unittest
from unittest.mock import patch

from sqlalchemy import select

from jobfindr_etl.config import load_settings
from jobfindr_etl.db.models import JobSourceListingORM, JobRevisionORM
from jobfindr_etl.liveness_dates import deadline_utc
from jobfindr_etl.normalization import normalize_raw_job
from jobfindr_etl.pipeline import _is_unchanged_known
from jobfindr_etl.schemas import RawJobEnvelope, SourceConfig
from jobfindr_etl.store import make_sqlite_store, normalize_sqlalchemy_url, ExistingListingRef


class DirectCatalog(unittest.TestCase):
    def test_postgres_uri_only(self):
        url = "postgresql://localhost:5433/jobfindr"
        with patch.dict(os.environ, {"POSTGRES_URI": url}, clear=True):
            self.assertEqual(load_settings(False).canonical_db_url, url)
            self.assertNotIn(url, str(load_settings(False).safe_summary()))

    def test_no_wrong_database_or_unverified_remote(self):
        for url in ("postgresql://localhost/postgres", "postgresql://example.org/jobfindr?sslmode=require",
                    "postgresql://localhost/jobfindr?host=elsewhere", "wrong"):
            with self.assertRaises(ValueError):
                normalize_sqlalchemy_url(url)

    def test_deadlines(self):
        self.assertIsNone(deadline_utc("invalid"))
        self.assertEqual(deadline_utc("2030-01-01").hour, 23)
        self.assertEqual(deadline_utc("2030-01-01T12:00:00+01:00").hour, 11)

    def test_verified_flags_cannot_survive_a_downgrade(self):
        store = make_sqlite_store()
        self.addCleanup(store.close)
        store.ensure_schema()
        source = SourceConfig(source_key="lever:sample", adapter="lever", board_token="sample")
        store.upsert_job_source(source)
        raw = RawJobEnvelope(source_key=source.source_key, adapter="lever", source_record_id="1",
            company_raw="Sample", title_raw="Engineer", location_raw="Remote - Nigeria",
            description_raw="Build APIs", posting_url="https://jobs.lever.co/sample/1",
            application_url="https://jobs.lever.co/sample/1/apply", raw_hash="first", verified_on_ats=True)
        record = normalize_raw_job(raw)
        run = store.start_run("manual", "daily")
        result = store.commit_job(run, record, {})
        ref = ExistingListingRef(result.source_listing_id, result.job_id, result.revision_id,
                                 "first", None, None, "open", verified_on_ats=True)
        self.assertFalse(_is_unchanged_known(ref, raw.model_copy(update={"verified_on_ats": False})))
        store.commit_job(run, record.model_copy(update={"verified_on_ats": False, "is_aggregator": True}), {})
        with store._session() as session:
            listing = session.scalars(select(JobSourceListingORM)).one()
            self.assertFalse(listing.verified_on_ats)
            self.assertTrue(listing.is_aggregator)
            self.assertTrue(session.scalars(select(JobRevisionORM)).one().v0_eligible)

    def test_repeated_capture_without_external_id(self):
        from jobfindr_etl.db.models import RawCaptureORM
        store = make_sqlite_store()
        self.addCleanup(store.close)
        store.ensure_schema()
        source = SourceConfig(source_key="lever:sample", adapter="lever", board_token="sample")
        store.upsert_job_source(source)
        run = store.start_run("manual", "daily")
        record = normalize_raw_job(RawJobEnvelope(source_key=source.source_key, adapter="lever",
            company_raw="Sample", title_raw="Engineer", location_raw="Remote - Nigeria",
            description_raw="Build APIs", posting_url="https://jobs.lever.co/sample/1",
            application_url="https://jobs.lever.co/sample/1/apply", raw_hash="no-id", verified_on_ats=True))
        first = store.commit_job(run, record, {})
        store.close_job_authoritatively(run, first.job_id, "missing")
        second = store.commit_job(run, record, {})
        self.assertEqual(first.job_id, second.job_id)
        with store._session() as session:
            self.assertIsNone(session.scalars(select(RawCaptureORM)).one().external_job_id)

    def test_postgres_runtime_never_bootstraps_tables(self):
        from jobfindr_etl.store import make_postgres_store
        store = make_postgres_store("postgresql://localhost:5433/jobfindr")
        self.addCleanup(store.close)
        with self.assertRaises(RuntimeError):
            store.ensure_schema()
        self.assertEqual(store.engine.pool.size(), 2)
