"""Run from project root: python -m transformation.run_silver --source all"""
from __future__ import annotations
import argparse
import logging
import time

from ingestion.discovery import ROOT
from ingestion.bronze_loader import connect
from .silver_processor import verify_and_lock, pending_files, historical_complete, transform_file

LOG = logging.getLogger("vision-ai.silver")


def run_once(conn,args):
    files = pending_files(conn,args.source)
    processed = failed = inserted = updated = skipped = rejected = repaired = late = 0
    gate = False
    for file_id,path,kind in files:
        if args.max_files is not None and processed+failed >= args.max_files:
            break
        if kind == "live" and not gate:
            if not historical_complete(conn):
                LOG.error("Finish all five canonical historical Silver files first.")
                return 1
            gate = True
        try:
            result = transform_file(conn,file_id)
            if result is None:
                continue
            processed += 1
            inserted += result.inserted
            updated += result.updated
            skipped += result.skipped
            rejected += result.quarantined
            repaired += result.repaired
            late += result.late_inserts
            LOG.info("SILVER %s | insert=%s update=%s skip=%s quarantine=%s repaired=%s late=%s",
                     path,result.inserted,result.updated,result.skipped,result.quarantined,
                     result.repaired,result.late_inserts)
        except Exception as exc:
            failed += 1
            LOG.error("FAILED %s | %s: %s",path,type(exc).__name__,str(exc)[:1800])
    LOG.info("SUMMARY | pending=%s processed=%s failed=%s inserted=%s updated=%s skipped=%s quarantined=%s repaired=%s late_inserts=%s",
             len(files),processed,failed,inserted,updated,skipped,rejected,repaired,late)
    return int(failed>0)


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--source",choices=["backfill","live","all"],default="all")
    parser.add_argument("--max-files",type=int,help="Limit pending files attempted")
    parser.add_argument("--watch",action="store_true",help="Poll for new loaded live files")
    parser.add_argument("--poll-seconds",type=int,default=10)
    args=parser.parse_args()
    if args.max_files is not None and args.max_files<1 or args.poll_seconds<1:
        parser.error("Limits must be positive")
    if args.watch and (args.source!="live" or args.max_files is not None):
        parser.error("--watch requires --source live and no --max-files")
    logging.basicConfig(level=logging.INFO,format="%(asctime)s | %(levelname)s | %(message)s")
    try:
        with connect(ROOT) as conn:
            verify_and_lock(conn)
            if args.watch:
                while True:
                    run_once(conn,args)
                    time.sleep(args.poll_seconds)
            return run_once(conn,args)
    except KeyboardInterrupt:
        LOG.info("Stopped. Committed Silver files remain processed; pending files retry.")
        return 0
    except Exception as exc:
        LOG.error("%s: %s",type(exc).__name__,str(exc)[:1800])
        return 1


if __name__=="__main__":
    raise SystemExit(main())
