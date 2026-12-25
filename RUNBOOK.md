# Jobfindr Daily Global ETL — Operator Runbook

## 1. Architecture & Data Boundary

```text
Exclusive PostgreSQL Advisory Lock (`pg_try_advisory_lock` on `AUTOCOMMIT` connection)
  -> Stage 1: Automatic Direct-ATS Board Discovery (`discovery.py`: HN Algolia + `robots.txt`/sitemaps + optional Brave Search — ZERO hardcoded companies or wrapper feeds)
       └─ Lightweight Live ATS Probe (Ashby, Greenhouse, US/EU Lever, Workable, SmartRecruiters)
          -> Persisted dynamically in `ingestion.job_sources` (`enabled=true` if active, `enabled=false` on definitive 404/empty, never blacklisted on transient errors)
  -> Stage 2: Scrape Enabled ATS Boards (`ingestion.job_sources`, ordered newly-discovered & least-recently-scraped first)
       -> Bounded Fetch (timeouts, rate pacing, streaming byte/page caps, FetchReceipt completeness)
       -> 1-Query Source Index Preload + Early Incremental Change Gate (`source_key` + `external_job_id`/canonical URL + `raw_hash`/ETag)
            ├─ Unchanged open or closed posting -> batched `last_seen_at`/`last_verified_at` touch; skip downstream & detail HTTP
            └─ New / materially changed posting
                 -> Optional lazy detail enrichment (e.g. SmartRecruiters `/postings/{id}`)
                 -> Deterministic parser (HTML/JSON-LD sections, versioned occupation taxonomy,
                    global geography + distinct Africa/EMEA/country scopes, conservative visa/sponsorship)
                 -> Deterministic completeness gate
                      ├─ Complete or optional-only omissions -> skip LLM
                      └─ Weakly structured + important missing semantic facts -> 1-pass PydanticAI structured output
                         (`JobExtractionPort` -> `PydanticAIJobExtractionAdapter`, `openai-responses:gpt-5-nano`,
                          compact short JSON keys, static cached system instructions)
                 -> Atomic commit to Canonical PostgreSQL (`ingestion` + `catalog` schemas via SQLAlchemy 2.0 ORM)
                    + Nigeria visibility and UTC deadline on the current revision
  -> FastAPI reads eligible fresh listings, searches and filters directly in PostgreSQL
  -> Auth0-protected Apply rechecks the current revision before redirect
```

## 2. Operational Ownership, Schedule & Alerts

- **Owner:** Jobfindr Data Operations Owner (repo owner `bencipher`).
- **Schedule:** `.github/workflows/daily_etl.yml` runs daily at `03:00 UTC` (`04:00 Africa/Lagos`) on standard public GitHub-hosted runners (`ubuntu-latest`, 60-minute job timeout, non-overlapping concurrency group `jobfindr-daily-etl`, `set -euo pipefail` so failures are never masked by `tee`).
- **Last-Success Visibility:**
  - GitHub Actions Job Summary displays redacted `RunMetrics` JSON (`run_id`, `status`, `started_at`, `finished_at`, per-source completeness, new/changed/unchanged/quarantined/closed counts, LLM calls/tokens).
  - Canonical SQL query for last successful run:
    ```sql
    SELECT run_id, run_mode, status, started_at, finished_at,
           total_fetched, total_new, total_changed, total_unchanged,
           total_quarantined, total_closed, llm_calls_used
    FROM ingestion.ingestion_runs
    ORDER BY started_at DESC
    LIMIT 10;
    ```
  - Operator query for discovered ATS boards that have returned 0 jobs for 3+ consecutive runs:
    ```sql
    SELECT source_key, adapter, enabled, consecutive_zero_runs, last_status, last_run_at
    FROM ingestion.job_sources
    WHERE consecutive_zero_runs >= 3
    ORDER BY consecutive_zero_runs DESC;
    ```
- **Alerting:** GitHub Actions sends failure notifications to repository watchers on non-zero exit (all sources failed, unhandled exception, or advisory lock collision). For partial failures (`status = 'partial_failure'`), inspect `ingestion.source_runs` and the Actions summary; optionally add a webhook notification step (Slack/email) once the owner approves the alert destination.

## 3. Production approval gate

The daily job never applies migrations. Keep JOBFINDR_ETL_ENABLED unset until explicitly authorized. Each service reads POSTGRES_URI from its own runtime. Never give the browser a database URL. Set the database path to /jobfindr. Use a protected loopback tunnel or a restricted remote connection with sslmode=verify-full and a trusted root certificate. The workflow does not establish an SSH tunnel. Verify the private route before enabling it.

1. Use separate roles for migrations, ingestion and FastAPI. Only the migration role owns DDL. The ETL writer needs ingestion and catalog DML. The API needs schema usage and SELECT on the catalog columns mapped in apply_service/store.py, SELECT/INSERT/DELETE on job_access.apply_grants and INSERT on job_access.feedback. No API access to raw captures, ingestion, or feedback reads. Test each role.
2. Confirm the dedicated database is empty. Verify backup and restore, PostgreSQL version, active connections, RAM, I/O and disk budget. Stop above 75% RAM or disk, when shared PostgreSQL approaches 8 GB, or if OEF performance is at risk. Enforce 128 MB shared_buffers, 4 MB work_mem, 25 connections and autovacuum. Each service pool is two connections per process with no overflow. Use a single API worker initially. Monitor data growth. Repeated raw records use deterministic keys. Distinct historical payloads still consume space.
3. Review offline DDL with `python -m alembic upgrade head --sql` using a disposable local URI. Only after owner approval run `python -m alembic upgrade head` with the migration role. The chain is 0001_initial_canonical, 0002_apply_grants, 0003_direct_catalog. The last migration removes the obsolete publication queue, creates UTC deadline and eligibility fields, adds read indexes and creates private feedback storage. It refuses populated job revisions or queued rows. Stop and prepare a separately reviewed data migration if either is nonempty. Do not reset a populated database.
4. Confirm ingestion.alembic_version is 0003_direct_catalog, six ingestion data tables, six catalog tables, and two job_access tables. Validate the writer with a bounded approved ingestion. Verify public IDs, filter results, blocked jobs, authenticated redirects, expiry and closure in FastAPI. Verify production routing and cache exclusions before switching traffic. Existing external rows and their old IDs are not imported.
5. Set GitHub secret POSTGRES_URI for the writer, plus optional OPENAI_API_KEY and BRAVE_SEARCH_API_KEY. Set JOBFINDR_ETL_ENABLED=true only for authorized runs.
6. **Configure GitHub Variables:**
   - `JOBFINDR_ENABLE_ATS_DISCOVERY` (`true`), `JOBFINDR_MAX_DISCOVERED_BOARDS_PER_RUN` (`25`)
   - `JOBFINDR_LLM_ENABLED` (`false` initially; enable only after verifying budget caps)
   - `JOBFINDR_LLM_MODEL` (`openai-responses:gpt-5-nano`; swappable to any PydanticAI model string such as `openai-responses:gpt-6-luna`, `anthropic:claude-haiku-5-5`, or `google-gla:gemini-2.5-flash-lite`)
   - `JOBFINDR_LLM_REASONING_EFFORT` (`minimal` for GPT-5-nano extraction cost control)
   - `JOBFINDR_LLM_MAX_CALLS_PER_RUN` (`200`), `JOBFINDR_LLM_MAX_CALLS_PER_MONTH` (`2000`)

## 4. Operator Recovery & Maintenance CLI

### Local Development & Step-Through Debugging (Docker Postgres + VS Code `launch.json`)
Set JOBFINDR_LOCAL_DB_PASSWORD in your shell to match the local-only debug connection. Start the isolated local PostgreSQL 16 container (port `5433`, zero impact on production):
```bash
docker compose -f docker-compose.local.yml up -d --wait
```
Then press **F5** in VS Code / Antigravity and choose:
- `Jobfindr ETL: Auto-Discover ATS Boards (Local Postgres)` — discovers live Ashby/Greenhouse/Lever/Workable/SmartRecruiters boards via HN Algolia + `robots.txt`/sitemaps and saves them into `ingestion.job_sources` (`python -m jobfindr_etl discover --max-probes 25`).
- `Jobfindr ETL: Run Full Pipeline (Local Postgres)` — runs Alembic migrations, auto-discovers new ATS boards, and scrapes all enabled boards in `ingestion.job_sources` (`run --log-level INFO`).
- `Jobfindr ETL: Debug Single Source / Adapter (Local Postgres)` — prompts for `--source` (`ashby`, `greenhouse`, `lever`, `workable`, `smartrecruiters`) and `--max-jobs` with `--no-discovery`.
- `Jobfindr ETL: Run Pipeline + PydanticAI LLM (Local Postgres)` — tests the GPT-5-nano fallback with a 10-call safety cap.

### Manually mark stale jobs and suppress stale listings
```bash
python -m jobfindr_etl mark-stale
```

### Run bounded HTTP URL liveness checks on stale listings
```bash
python -m jobfindr_etl check-liveness --limit 50
```
(Closes a job ONLY on HTTP 404/410 or explicit closed-posting markers; 401/403/429/5xx/timeouts/JS shells NEVER close listings.)

### Re-run a failed or partial daily ingestion
Trigger `.github/workflows/daily_etl.yml` manually via `workflow_dispatch` (or locally with `python -m jobfindr_etl run`).
- Already-seen unchanged open or closed jobs hit the early fingerprint gate and skip detail fetches, normalization, LLM calls.
- Partial/failed source fetches never close last-known-good listings.

### Inspect & resolve quarantined records
```sql
SELECT id, source_key, canonical_url, reason_code, reason_detail, created_at
FROM ingestion.quarantine_records
WHERE resolved_at IS NULL
ORDER BY created_at DESC
LIMIT 50;
```
Fix the adapter or parser rule, re-run the pipeline, and mark resolved rows with `resolved_at = NOW()`.

### Review cross-source duplicate candidates
```sql
SELECT dc.id, dc.job_a_id, dc.job_b_id, dc.match_reason, dc.similarity_score
FROM catalog.duplicate_candidates dc
WHERE dc.status = 'pending_review'
ORDER BY dc.created_at DESC
LIMIT 50;
```

### Rollback

Disable JOBFINDR_ETL_ENABLED and stop writes. Roll the application back only to compatible code. Downgrades of 0003 require empty job revisions and feedback. Use a forward repair or an approved restore for populated databases. Never downgrade through the base schema on production.
