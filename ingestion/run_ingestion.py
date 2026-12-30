"""Stage 2.2 command line: normalize source files and incrementally load Bronze.

Always run from the vision-ai project root via python -m ingestion.run_ingestion.
"""
from __future__ import annotations

import argparse
import logging
from pathlib import Path
import time

from .discovery import ROOT, backfill_sources, live_sources, verify_source
from .normalization import stage_file
from .bronze_loader import connect, verify_database, backfill_is_loaded, ingest_file, loaded_index, check_identity

LOG = logging.getLogger("vision-ai.ingestion")


def execute_once(args, conn=None) -> int:
    historical, cutoff = backfill_sources(ROOT)
    files = historical.copy() if args.source in ("backfill", "all") else []
    if args.source in ("live", "all"):
        files += live_sources(ROOT, args.live_dir, args.live_mode,
                              cutoff if args.live_mode == "simulation" else None)
    staged_files = skipped = failed = rows_read = rows_bronze = rejects = 0
    checked_backfill = False
    loaded = {} if conn is None else loaded_index(conn)
    for source in files:
        if args.max_files is not None and staged_files + failed >= args.max_files:
            break
        if conn is not None and source.source_kind == "live" and not checked_backfill:
            if not backfill_is_loaded(conn, historical):
                LOG.error("Complete the five historical files before loading canonical live data.")
                return 1
            checked_backfill = True
        try:
            if source.source_path in loaded:
                check_identity(source, loaded[source.source_path])
                if args.verify_loaded:
                    verify_source(source)
                skipped += 1
                continue
            result = (stage_file(ROOT, source) if conn is None
                      else ingest_file(conn, ROOT, source, args.verify_loaded))
            if result is None:
                skipped += 1
                continue
            staged_files += 1
            rows_read += result.rows_read
            rows_bronze += result.rows_bronze
            rejects += result.rows_quarantined
            LOG.info("%s %s | read=%s bronze=%s quarantine=%s",
                     "STAGED" if conn is None else "LOADED",
                     source.source_path, result.rows_read, result.rows_bronze, result.rows_quarantined)
        except Exception as exc:
            failed += 1
            LOG.error("FAILED %s | %s: %s", source.source_path, type(exc).__name__, str(exc)[:1800])
    LOG.info("SUMMARY | discovered=%s %s=%s skipped=%s failed=%s read=%s bronze=%s quarantined=%s",
             len(files), "staged" if conn is None else "loaded", staged_files, skipped, failed,
             rows_read, rows_bronze, rejects)
    return int(failed > 0)


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--source", choices=["backfill", "live", "all"], default="backfill")
    parser.add_argument("--stage-only", action="store_true", help="Offline normalization only; no database writes")
    parser.add_argument("--live-dir", default="data/live", help="Alternate live root for stage-only tests")
    parser.add_argument("--live-mode", choices=["simulation", "realtime", "quality_demo"], default="simulation")
    parser.add_argument("--max-files", type=int, help="Limit the number of files attempted (skips do not count)")
    parser.add_argument("--verify-loaded", action="store_true", help="Rehash already-loaded raw sources; slower")
    parser.add_argument("--watch", action="store_true", help="Poll the canonical live folder continuously")
    parser.add_argument("--poll-seconds", type=int, default=10)
    args = parser.parse_args()
    if args.max_files is not None and args.max_files < 1:
        parser.error("--max-files must be positive")
    if args.poll_seconds < 1:
        parser.error("--poll-seconds must be positive")
    if not args.stage_only and (args.live_mode != "simulation" or args.live_dir != "data/live"):
        parser.error("Only canonical data/live/simulation may load into vision-ai. Test modes require --stage-only.")
    if args.watch and (args.stage_only or args.source != "live" or args.max_files is not None):
        parser.error("--watch requires --source live, database loading, and no --max-files")
    logging.basicConfig(level=logging.INFO, format="%(asctime)s | %(levelname)s | %(message)s")
    try:
        if args.stage_only:
            return execute_once(args)
        with connect(ROOT) as conn:
            verify_database(conn)
            if args.watch:
                while True:
                    execute_once(args, conn)
                    time.sleep(args.poll_seconds)
            return execute_once(args, conn)
    except KeyboardInterrupt:
        LOG.info("Stopped. Committed files are safe; rerun to continue.")
        return 0
    except Exception as exc:
        LOG.error("%s: %s", type(exc).__name__, str(exc)[:1800])
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
