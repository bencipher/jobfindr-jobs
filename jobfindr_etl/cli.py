"""CLI entrypoint for Jobfindr daily global ETL using composition root DI."""

from __future__ import annotations

import argparse
from dataclasses import replace
import json
import logging
import sys
from typing import Optional

from .config import load_settings
from .store import normalize_sqlalchemy_url
from .container import build_container
from .liveness import check_url_liveness
from .pipeline import ConcurrentRunError
from .schemas import ActiveState


def _build_parser() -> argparse.ArgumentParser:
    common = argparse.ArgumentParser(add_help=False)
    common.add_argument("--log-level", default="INFO", choices=["DEBUG", "INFO", "WARNING", "ERROR"])

    parser = argparse.ArgumentParser(prog="jobfindr_etl", description="Jobfindr daily global ETL pipeline")
    sub = parser.add_subparsers(dest="command", required=True)

    run_p = sub.add_parser("run", parents=[common], help="Execute global ETL ingestion")
    run_p.add_argument(
        "--source",
        default=None,
        help="Optional source_key (e.g. ashby:zapier) or adapter name (e.g. ashby, greenhouse, lever, workable, smartrecruiters)",
    )
    run_p.add_argument("--max-jobs", type=int, default=None, help="Override max jobs per source for local debugging")
    run_p.add_argument("--no-discovery", action="store_true", help="Skip ATS discovery lane during local debugging")

    disc_p = sub.add_parser(
        "discover",
        parents=[common],
        help="Run automatic ATS lead discovery (HN Algolia + robots.txt/sitemaps + optional Brave) and persist into ingestion.job_sources",
    )
    disc_p.add_argument("--max-probes", type=int, default=None, help="Max new ATS boards to live-probe this run")

    sub.add_parser("mark-stale", parents=[common], help="Mark overdue open jobs stale and suppress V0 listings")

    live_p = sub.add_parser("check-liveness", parents=[common], help="Run bounded URL liveness checks on stale jobs")
    live_p.add_argument("--limit", type=int, default=50, help="Max stale jobs to check")

    sub.add_parser("check-config", parents=[common], help="Print redacted ETL runtime configuration")
    return parser


def main(argv: Optional[list[str]] = None) -> int:
    args = _build_parser().parse_args(argv)

    logging.basicConfig(
        level=getattr(logging, args.log_level),
        format="%(asctime)s %(levelname)s %(name)s %(message)s",
    )

    settings = load_settings()
    if args.command == "run":
        if args.max_jobs is not None:
            settings = replace(settings, max_jobs_per_source=max(1, args.max_jobs))
        if args.no_discovery:
            settings = replace(settings, enable_ats_discovery=False)
    elif args.command == "discover":
        settings = replace(settings, enable_ats_discovery=True)

    if args.command == "check-config":
        print(json.dumps(settings.safe_summary(), indent=2))
        if not settings.canonical_db_url:
            return 0 if settings.sqlite_fallback_path else 1
        try:
            normalize_sqlalchemy_url(settings.canonical_db_url)
        except ValueError:
            print("Invalid POSTGRES_URI. Check the jobfindr database and TLS settings.", file=sys.stderr)
            return 1
        return 0

    container = build_container(settings)
    try:
        if args.command == "discover":
            max_probes = (
                settings.max_discovered_boards_per_run
                if args.max_probes is None
                else max(0, args.max_probes)
            )
            # Share the same advisory lock as `run` so `discover` and `run` never race on `ingestion.job_sources`
            with container.store.pipeline_lock("jobfindr_etl_run") as acquired:
                if not acquired:
                    print(json.dumps({"error": "pipeline_lock_held"}))
                    return 1
                summary = container.run_lead_discovery(max_probes=max_probes)
            print(json.dumps(summary.to_dict(), indent=2))
            return 0
        if args.command == "mark-stale":
            with container.store.pipeline_lock("jobfindr_etl_run") as acquired:
                if not acquired:
                    print(json.dumps({"error": "pipeline_lock_held"}))
                    return 1
                stale_count = container.store.mark_stale_jobs(
                    settings.stale_after_hours,
                )
            print(json.dumps({"stale_marked": stale_count, "stale_after_hours": settings.stale_after_hours}))
            return 0

        if args.command == "check-liveness":
            with container.store.pipeline_lock("jobfindr_etl_liveness") as acquired:
                if not acquired:
                    print(json.dumps({"error": "liveness_lock_held"}))
                    return 1
                targets = container.store.list_liveness_targets(limit=max(1, args.limit), stale_only=True)
                checked = 0
                closed = 0
                uncertain = 0
                failed = 0
                for target in targets:
                    res = check_url_liveness(target.canonical_url, target.title, http=container.http_client)
                    checked += 1
                    if res.state == ActiveState.CLOSED:
                        if container.store.close_job_authoritatively(
                            "liveness_cli", target.job_id, f"url_liveness:{res.reason}"
                        ):
                            closed += 1
                    elif res.state == ActiveState.VERIFICATION_FAILED:
                        failed += 1
                    else:
                        uncertain += 1
            print(json.dumps({"checked": checked, "closed": closed, "uncertain": uncertain, "failed": failed}))
            return 0

        pipeline = container.build_pipeline()
        try:
            metrics = pipeline.run(source_filter=args.source)
        except ConcurrentRunError as exc:
            print(json.dumps({"status": "skipped_lock_held", "error": str(exc)}))
            return 1
        print(metrics.model_dump_json(indent=2))
        return 0 if metrics.status != "failed" else 1
    finally:
        container.close()


if __name__ == "__main__":
    sys.exit(main())
