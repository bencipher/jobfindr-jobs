"""Unit tests for pluggable automatic ATS lead discovery providers, security bounds, and Run-1 flow."""

from __future__ import annotations

import gzip
import json
import tempfile
from pathlib import Path
import unittest

import httpx
from sqlalchemy import select

from jobfindr_etl.adapters import BoundedHttpClient
from jobfindr_etl.adapters.base import UnsafeRedirectOrUrlError
from jobfindr_etl.config import ETLSettings
from jobfindr_etl.db.models import JobORM, JobSourceORM
from jobfindr_etl.discovery import (
    BraveSearchLeadProvider,
    DiscoveredBoardCandidate,
    HNAlgoliaLeadProvider,
    RobotsSitemapLeadProvider,
    _safe_gunzip,
    collect_provider_candidates,
    discover_and_persist_boards,
    extract_ats_candidates_from_text,
)
from jobfindr_etl.pipeline import JobfindrPipeline
from jobfindr_etl.store import make_sqlite_store


class TestLeadDiscoveryProviders(unittest.TestCase):
    def test_hn_algolia_unescapes_html_and_fairly_samples_all_ats_queries(self):
        def handler(request: httpx.Request) -> httpx.Response:
            q = request.url.params.get("query", "")
            if "ashbyhq" in q:
                # 10 ashby links — must NOT starve greenhouse/lever on small max_candidates!
                links = "\n".join(
                    f"https:&#x2F;&#x2F;jobs.ashbyhq.com&#x2F;ashco{i}&#x2F;11111111-1111-1111-1111-111111111111"
                    for i in range(10)
                )
                return httpx.Response(200, json={"hits": [{"comment_text": links}]})
            if "greenhouse" in q:
                return httpx.Response(
                    200,
                    json={"hits": [{"comment_text": "Join us: https://job-boards.greenhouse.io/greenstartup/jobs/999"}]},
                )
            if "lever.co" in q:
                return httpx.Response(
                    200,
                    json={"hits": [{"comment_text": "Open: https://jobs.eu.lever.co/euroco/11111111-1111-1111-1111-111111111111"}]},
                )
            return httpx.Response(200, json={"hits": []})

        client = httpx.Client(transport=httpx.MockTransport(handler))
        http = BoundedHttpClient(max_retries=1, client=client, sleep_fn=lambda _: None)
        try:
            cands = HNAlgoliaLeadProvider().discover(http, max_candidates=10)
            keys = {c.source_key for c in cands}
            self.assertIn("greenhouse:greenstartup", keys)
            self.assertIn("lever:euroco", keys)
            self.assertTrue(any(k.startswith("ashby:ashco") for k in keys))
        finally:
            client.close()

    def test_robots_sitemap_follows_gzip_sitemapindex_and_blocks_cross_host_ssrf(self):
        index_xml = (
            '<?xml version="1.0" encoding="UTF-8"?>'
            "<sitemapindex>"
            "<sitemap><loc>https://evil.example.com/ssrf.xml</loc></sitemap>"
            "<sitemap><loc>https://himalayas.app/sitemap-companies1.xml.gz</loc></sitemap>"
            "</sitemapindex>"
        )
        child_xml = (
            '<?xml version="1.0" encoding="UTF-8"?>'
            "<urlset>"
            "<url><loc>https://himalayas.app/companies/tech/python</loc></url>"
            "<url><loc>https://himalayas.app/companies/acme-remote/tech-stack</loc></url>"
            "<url><loc>https://himalayas.app/companies/acme-remote</loc></url>"
            "</urlset>"
        )
        requested = []

        def handler(request: httpx.Request) -> httpx.Response:
            url = str(request.url)
            requested.append(url)
            if url.endswith("/robots.txt"):
                noise_lines = "\n".join(
                    f"Sitemap: https://himalayas.app/sitemap-companies-technologies-{i}.xml.gz"
                    for i in range(35)
                )
                return httpx.Response(
                    200,
                    text=(
                        "User-agent: *\n"
                        "Sitemap: https://himalayas.app/sitemap-companies.xml.gz # inline comment\n"
                        f"{noise_lines}\n"
                    ),
                )
            if url.endswith("/sitemap-companies.xml.gz"):
                return httpx.Response(200, content=gzip.compress(index_xml.encode("utf-8")))
            if url.endswith("/sitemap-companies1.xml.gz"):
                return httpx.Response(200, content=gzip.compress(child_xml.encode("utf-8")))
            return httpx.Response(404)

        client = httpx.Client(transport=httpx.MockTransport(handler))
        http = BoundedHttpClient(max_retries=1, client=client, sleep_fn=lambda _: None)
        try:
            cands = RobotsSitemapLeadProvider(hosts=["https://himalayas.app"], max_sitemaps_per_host=3).discover(
                http, max_candidates=10
            )
            keys = [c.source_key for c in cands]
            self.assertIn("ashby:acme-remote", keys)
            self.assertIn("greenhouse:acme-remote", keys)
            self.assertIn("lever:acme-remote", keys)
            self.assertFalse(any(":tech" in k for k in keys))
            self.assertFalse(any("evil.example.com" in u for u in requested))
        finally:
            client.close()

    def test_robots_sitemap_caps_runaway_404_children_and_blocks_gzip_bomb(self):
        # Gzip bomb test: 200 KB of zeros compresses tiny, must abort under a 16 KB cap
        tiny_bomb = gzip.compress(b"A" * 200_000)
        self.assertIsNone(_safe_gunzip(tiny_bomb, max_bytes=16_384))

        # Runaway 404 sitemapindex test: 50 dead child sitemaps must halt after max_sitemaps_per_host attempts
        children = "".join(
            f"<sitemap><loc>https://himalayas.app/sitemap-companies-{i}.xml</loc></sitemap>" for i in range(50)
        )
        index_xml = f"<sitemapindex>{children}</sitemapindex>"
        fetches = 0

        def handler(request: httpx.Request) -> httpx.Response:
            nonlocal fetches
            url = str(request.url)
            if url.endswith("/robots.txt"):
                return httpx.Response(200, text="Sitemap: https://himalayas.app/index.xml\n")
            fetches += 1
            if url.endswith("/index.xml"):
                return httpx.Response(200, content=index_xml.encode("utf-8"))
            return httpx.Response(404)

        client = httpx.Client(transport=httpx.MockTransport(handler))
        http = BoundedHttpClient(max_retries=1, client=client, sleep_fn=lambda _: None)
        try:
            RobotsSitemapLeadProvider(hosts=["https://himalayas.app"], max_sitemaps_per_host=3).discover(
                http, max_candidates=10
            )
            self.assertEqual(fetches, 3)
        finally:
            client.close()

    def test_manual_redirect_loop_blocks_ssrf_hop_and_strips_custom_secret_header_cross_origin(self):
        seen_urls = []
        seen_headers = []

        def handler(request: httpx.Request) -> httpx.Response:
            seen_urls.append(str(request.url))
            seen_headers.append(dict(request.headers))
            if "api.search.brave.com" in str(request.url):
                return httpx.Response(302, headers={"Location": "http://169.254.169.254/latest/meta-data/"})
            if "example.com/start" in str(request.url):
                return httpx.Response(302, headers={"Location": "https://other.example.org/final"})
            return httpx.Response(200, json={"ok": True})

        client = httpx.Client(transport=httpx.MockTransport(handler), follow_redirects=False)
        http = BoundedHttpClient(max_retries=1, client=client, sleep_fn=lambda _: None)
        try:
            # 1. Cross-host redirect with allowed_host_suffix MUST fail BEFORE contacting metadata IP!
            with self.assertRaises(UnsafeRedirectOrUrlError):
                http.get_json(
                    "https://api.search.brave.com/res/v1/web/search?q=test",
                    headers={"X-Subscription-Token": "secret-token"},
                    allowed_host_suffix="api.search.brave.com",
                )
            self.assertFalse(any("169.254.169.254" in u for u in seen_urls))

            # 2. General cross-origin redirect strips custom auth headers like X-Subscription-Token
            seen_headers.clear()
            http.get_json(
                "https://example.com/start",
                headers={"X-Subscription-Token": "secret-token"},
            )
            self.assertEqual(len(seen_headers), 2)
            self.assertNotIn("x-subscription-token", {k.lower() for k in seen_headers[1]})
        finally:
            client.close()

    def test_ashby_slug_sanitizes_trailing_dot_and_rejects_path_traversal(self):
        cands = extract_ats_candidates_from_text(
            "Check https://jobs.ashbyhq.com/linear. and https://jobs.ashbyhq.com/.. and https://jobs.ashbyhq.com/foo..bar"
        )
        self.assertEqual([c.source_key for c in cands], ["ashby:linear"])

    def test_transient_503_probe_does_not_blacklist_board_while_404_does(self):
        def handler(request: httpx.Request) -> httpx.Response:
            if "flakyco" in str(request.url):
                return httpx.Response(503, text="Upstream busy")
            return httpx.Response(404, text="Not found")

        client = httpx.Client(transport=httpx.MockTransport(handler))
        http = BoundedHttpClient(max_retries=1, client=client, sleep_fn=lambda _: None)
        store = make_sqlite_store(":memory:")
        try:
            store.ensure_schema()
            summary = discover_and_persist_boards(
                [
                    DiscoveredBoardCandidate("ashby", "flakyco", discovered_from="hn_algolia"),
                    DiscoveredBoardCandidate("ashby", "dead404", discovered_from="hn_algolia"),
                ],
                store,
                http,
                max_probes=10,
            )
            self.assertEqual(summary.transient_errors, 1)
            self.assertEqual(summary.disabled, 1)
            with store._session() as session:
                # Transient 503 MUST NOT be written as disabled so next run retries it!
                self.assertIsNone(session.get(JobSourceORM, "ashby:flakyco"))
                dead = session.get(JobSourceORM, "ashby:dead404")
                self.assertIsNotNone(dead)
                self.assertFalse(dead.enabled)
        finally:
            store.close()
            client.close()

    def test_collect_provider_candidates_avoids_run2_starvation_via_known_keys_and_fair_quotas(self):
        class _P1:
            provider_name = "p1"

            def discover(self, http, *, max_candidates=50, known_source_keys=None):
                known = known_source_keys or set()
                items = [DiscoveredBoardCandidate("ashby", f"old{i}", discovered_from="p1") for i in range(10)]
                return [c for c in items if c.source_key not in known][:max_candidates]

        class _P2:
            provider_name = "p2"

            def discover(self, http, *, max_candidates=50, known_source_keys=None):
                return [DiscoveredBoardCandidate("greenhouse", "fresh2", discovered_from="p2")]

        http = BoundedHttpClient(max_retries=1, sleep_fn=lambda _: None)
        try:
            known = {f"ashby:old{i}" for i in range(10)}
            cands = collect_provider_candidates([_P1(), _P2()], http, max_candidates=10, known_source_keys=known)
            self.assertEqual([c.source_key for c in cands], ["greenhouse:fresh2"])
        finally:
            http.close()

    def test_brave_search_provider_extracts_ats_candidates(self):
        def handler(request: httpx.Request) -> httpx.Response:
            self.assertEqual(request.headers.get("X-Subscription-Token"), "test-brave-key")
            return httpx.Response(
                200,
                json={"web": {"results": [{"url": "https://jobs.ashbyhq.com/bravestartup/jobs"}]}},
            )

        client = httpx.Client(transport=httpx.MockTransport(handler))
        http = BoundedHttpClient(max_retries=1, client=client, sleep_fn=lambda _: None)
        try:
            cands = BraveSearchLeadProvider(api_key="test-brave-key").discover(http, max_candidates=10)
            self.assertEqual([c.source_key for c in cands], ["ashby:bravestartup"])
        finally:
            client.close()

    def test_run1_auto_discovers_promotes_and_immediately_scrapes_discovered_ashby_board(self):
        class _FakeLeadProvider:
            provider_name = "fake_leads"

            def discover(self, http, *, max_candidates=50, known_source_keys=None):
                return [
                    DiscoveredBoardCandidate(adapter="ashby", board_token="newstartup", discovered_from="fake_leads"),
                    DiscoveredBoardCandidate(adapter="lever", board_token="deadco", discovered_from="fake_leads"),
                ]

        def handler(request: httpx.Request) -> httpx.Response:
            url = str(request.url)
            if "api.ashbyhq.com/posting-api/job-board/newstartup" in url:
                return httpx.Response(
                    200,
                    json={
                        "jobs": [
                            {
                                "id": "ash-99",
                                "title": "Remote Backend Engineer",
                                "jobUrl": "https://jobs.ashbyhq.com/newstartup/ash-99",
                                "applyUrl": "https://jobs.ashbyhq.com/newstartup/ash-99/apply",
                                "location": "Remote - Africa",
                                "isRemote": True,
                                "descriptionPlain": "Build Python APIs remotely from Nigeria or Africa.",
                            }
                        ]
                    },
                )
            return httpx.Response(404)

        client = httpx.Client(transport=httpx.MockTransport(handler))
        http = BoundedHttpClient(max_retries=1, client=client, sleep_fn=lambda _: None)
        store = make_sqlite_store(":memory:")
        try:
            store.ensure_schema()
            with tempfile.TemporaryDirectory() as td:
                src_file = Path(td) / "sources.json"
                src_file.write_text(json.dumps({"version": "test", "sources": []}), encoding="utf-8")

                pipe = JobfindrPipeline(
                    settings=ETLSettings(
                        sources_config_path=str(src_file),
                        enable_ats_discovery=True,
                        max_discovered_boards_per_run=10,
                    ),
                    store=store,
                    http_client=http,
                    lead_providers=[_FakeLeadProvider()],
                )
                m1 = pipe.run()
                self.assertEqual(m1.sources_complete, 1)
                self.assertEqual(m1.new, 1)

                with store._session() as session:
                    live_src = session.get(JobSourceORM, "ashby:newstartup")
                    dead_src = session.get(JobSourceORM, "lever:deadco")
                    jobs = session.scalars(select(JobORM)).all()
                    self.assertIsNotNone(live_src)
                    self.assertTrue(live_src.enabled)
                    self.assertIsNotNone(dead_src)
                    self.assertFalse(dead_src.enabled)
                    self.assertEqual(len(jobs), 1)

                # Run 2: loads ashby:newstartup from ingestion.job_sources automatically without any sources.json!
                pipe2 = JobfindrPipeline(
                    settings=ETLSettings(
                        enable_ats_discovery=False,
                    ),
                    store=store,
                    http_client=http,
                )
                m2 = pipe2.run()
                self.assertEqual(m2.sources_complete, 1)
                self.assertEqual(m2.unchanged, 1)
        finally:
            store.close()
            client.close()

    def test_interleaving_prevents_hn_starving_sitemap_and_skips_redundant_sitemap_ats_guesses(self):
        class _ManyHN:
            provider_name = "hn_algolia"

            def discover(self, http, *, max_candidates=50, known_source_keys=None):
                return [
                    DiscoveredBoardCandidate("ashby", f"hnco{i}", discovered_from="hn_algolia")
                    for i in range(15)
                ][:max_candidates]

        class _Sitemap:
            provider_name = "robots_sitemap"

            def discover(self, http, *, max_candidates=50, known_source_keys=None):
                return [
                    DiscoveredBoardCandidate("ashby", "sitemapco", discovered_from="robots_sitemap:himalayas.app"),
                    DiscoveredBoardCandidate("greenhouse", "sitemapco", discovered_from="robots_sitemap:himalayas.app"),
                    DiscoveredBoardCandidate("lever", "sitemapco", discovered_from="robots_sitemap:himalayas.app"),
                ][:max_candidates]

        probed_urls = []

        def handler(request: httpx.Request) -> httpx.Response:
            url = str(request.url)
            probed_urls.append(url)
            if "api.ashbyhq.com/posting-api/job-board/sitemapco" in url:
                return httpx.Response(200, json={"jobs": [{"id": "1", "title": "Eng"}]})
            return httpx.Response(404)

        client = httpx.Client(transport=httpx.MockTransport(handler))
        http = BoundedHttpClient(max_retries=1, client=client, sleep_fn=lambda _: None)
        store = make_sqlite_store(":memory:")
        try:
            store.ensure_schema()
            cands = collect_provider_candidates([_ManyHN(), _Sitemap()], http, max_candidates=20)
            # First two items MUST interleave provider 1 and provider 2 (no starvation!)
            self.assertEqual(cands[0].source_key, "ashby:hnco0")
            self.assertEqual(cands[1].source_key, "ashby:sitemapco")

            summary = discover_and_persist_boards(cands, store, http, max_probes=6)
            self.assertEqual(summary.active_boards_saved, 1)
            self.assertEqual(summary.to_dict()["saved_source_keys"], ["ashby:sitemapco"])
            # Once ashby:sitemapco verified, greenhouse:sitemapco and lever:sitemapco MUST NOT be probed!
            self.assertFalse(any("boards-api.greenhouse.io/v1/boards/sitemapco" in u for u in probed_urls))
            self.assertFalse(any("api.lever.co/v0/postings/sitemapco" in u for u in probed_urls))
            # Humanized display name fallback ("sitemapco" -> "Sitemapco")
            self.assertEqual(summary.saved_sources[0].company_name, "Sitemapco")

            # Run 2 via run_board_discovery: must seed verified_board_slugs from enabled DB boards so
            # greenhouse:sitemapco and lever:sitemapco are STILL skipped on Run 2+!
            from jobfindr_etl.discovery import run_board_discovery

            probed_urls.clear()
            summary2 = run_board_discovery([_Sitemap()], store, http, max_probes=6)
            self.assertEqual(summary2.boards_checked, 0)
            self.assertEqual(probed_urls, [])
        finally:
            store.close()
            client.close()

    def test_eu_lever_discovery_probes_and_scrapes_api_eu_lever_co_without_mutating_caller_set(self):
        from jobfindr_etl.adapters import get_adapter

        cands = extract_ats_candidates_from_text(
            "Apply on EU Lever: https://jobs.eu.lever.co/euro-fintech/11111111-1111-1111-1111-111111111111"
        )
        self.assertEqual(len(cands), 1)
        self.assertEqual(cands[0].source_key, "lever:euro-fintech")
        self.assertEqual(cands[0].feed_url, "https://api.eu.lever.co/v0/postings/euro-fintech")

        def handler(request: httpx.Request) -> httpx.Response:
            url = str(request.url)
            if "api.eu.lever.co/v0/postings/euro-fintech" in url:
                return httpx.Response(
                    200,
                    json=[
                        {
                            "id": "eu-1",
                            "text": "Senior Engineer",
                            "hostedUrl": "https://jobs.eu.lever.co/euro-fintech/eu-1",
                            "categories": {"location": "Remote - EMEA"},
                            "workplaceType": "remote",
                            "descriptionPlain": "Remote across EMEA.",
                        }
                    ],
                )
            # US api.lever.co returns 404 for EU-hosted Lever boards!
            return httpx.Response(404)

        client = httpx.Client(transport=httpx.MockTransport(handler))
        http = BoundedHttpClient(max_retries=1, client=client, sleep_fn=lambda _: None)
        store = make_sqlite_store(":memory:")
        try:
            store.ensure_schema()
            caller_known = {"ashby:existing"}
            summary = discover_and_persist_boards(cands, store, http, known_source_keys=caller_known)
            # Must NOT mutate caller's set in place!
            self.assertEqual(caller_known, {"ashby:existing"})
            self.assertEqual(summary.active_boards_saved, 1)
            saved_cfg = summary.saved_sources[0]
            self.assertEqual(saved_cfg.company_name, "Euro Fintech")
            self.assertEqual(saved_cfg.feed_url, "https://api.eu.lever.co/v0/postings/euro-fintech")

            receipt = get_adapter("lever").fetch(saved_cfg, http)
            self.assertEqual(receipt.status, "complete")
            self.assertEqual(receipt.fetched_count, 1)
        finally:
            store.close()
            client.close()

    def test_ashby_percent_encoded_space_slug_and_scrapeable_compensation_and_two_level_gzip_sitemap(self):
        from jobfindr_etl.adapters import get_adapter

        # 1. Scale%20Army%20Careers URL discovery & AshbyAdapter fetch with ?includeCompensation=true
        cands = extract_ats_candidates_from_text(
            "Hiring now: https://jobs.ashbyhq.com/Scale%20Army%20Careers/11111111-1111-1111-1111-111111111111"
        )
        self.assertEqual(len(cands), 1)
        self.assertEqual(cands[0].board_token, "Scale Army Careers")
        self.assertEqual(cands[0].source_key, "ashby:scale army careers")

        seen_urls = []

        def handler(request: httpx.Request) -> httpx.Response:
            url = str(request.url)
            seen_urls.append(url)
            if "api.ashbyhq.com/posting-api/job-board/Scale%20Army%20Careers" in url:
                return httpx.Response(
                    200,
                    json={
                        "jobs": [
                            {
                                "id": "sa-1",
                                "title": "Senior Growth Engineer",
                                "jobUrl": "https://jobs.ashbyhq.com/Scale%20Army%20Careers/sa-1",
                                "location": "Remote - EMEA",
                                "secondaryLocations": [{"location": "Remote - Africa"}],
                                "isRemote": True,
                                "compensation": {
                                    "compensationTierSummary": None,
                                    "scrapeableCompensationSalarySummary": "$120K – $160K",
                                },
                                "descriptionPlain": "Scale Army (https://scalearmy.com) builds growth systems remotely.",
                            }
                        ]
                    },
                )
            if url.endswith("/robots.txt"):
                return httpx.Response(200, text="Sitemap: https://himalayas.app/root-index.xml.gz\n")
            if url.endswith("/root-index.xml.gz"):
                lvl1 = "<sitemapindex><sitemap><loc>https://himalayas.app/sitemap-companies.xml.gz</loc></sitemap></sitemapindex>"
                return httpx.Response(200, content=gzip.compress(lvl1.encode("utf-8")))
            if url.endswith("/sitemap-companies.xml.gz"):
                lvl2 = "<sitemapindex><sitemap><loc>https://himalayas.app/sitemap-companies1.xml.gz</loc></sitemap></sitemapindex>"
                return httpx.Response(200, content=gzip.compress(lvl2.encode("utf-8")))
            if url.endswith("/sitemap-companies1.xml.gz"):
                leaf = (
                    "<urlset>"
                    "<url><loc>https://himalayas.app/companies/himalayas</loc></url>"
                    "<url><loc>https://himalayas.app/companies/deeplevel</loc></url>"
                    "</urlset>"
                )
                return httpx.Response(200, content=gzip.compress(leaf.encode("utf-8")))
            return httpx.Response(404)

        client = httpx.Client(transport=httpx.MockTransport(handler))
        http = BoundedHttpClient(max_retries=1, client=client, sleep_fn=lambda _: None)
        store = make_sqlite_store(":memory:")
        try:
            store.ensure_schema()
            summary = discover_and_persist_boards(cands, store, http)
            self.assertEqual(summary.active_boards_saved, 1)
            cfg = summary.saved_sources[0]
            receipt = get_adapter("ashby").fetch(cfg, http)
            self.assertEqual(receipt.status, "complete")
            self.assertEqual(receipt.records[0].salary_raw, "$120K – $160K")
            self.assertIn("Remote - Africa", receipt.records[0].location_raw or "")

            # 2. Two-level nested .xml.gz sitemapindex -> .xml.gz sitemapindex -> .xml.gz urlset
            sm_cands = RobotsSitemapLeadProvider(hosts=["https://himalayas.app"]).discover(http, max_candidates=10)
            sm_keys = [c.source_key for c in sm_cands]
            self.assertIn("ashby:deeplevel", sm_keys)
            # Dynamic self-host brand skip ("himalayas" on himalayas.app skipped without hardcoding!)
            self.assertFalse(any(":himalayas" in k for k in sm_keys))
        finally:
            store.close()
            client.close()


if __name__ == "__main__":
    unittest.main()
