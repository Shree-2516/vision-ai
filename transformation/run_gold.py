"""Run from project root: python -m transformation.run_gold --source all"""
from __future__ import annotations
import argparse
import logging
import time
from pathlib import Path
from ingestion.discovery import ROOT
from ingestion.bronze_loader import connect
from .gold_rules import DEFAULT_POLICY_PATH,load_policy
from .gold_processor import (verify_and_lock,pending_files,historical_complete,
                             process_batch,process_health_only)
LOG=logging.getLogger("vision-ai.gold")


def run_once(conn,args,policies):
    totals=[0,0,0,0]
    batches=0
    kinds=("backfill","live") if args.source=="all" else (args.source,)
    for source in kinds:
        if source=="live" and not historical_complete(conn):
            LOG.error("Finish all five historical Bronze → Silver → Gold files first.")
            return 1
        while args.max_batches is None or batches<args.max_batches:
            files=pending_files(conn,source,args.batch_files)
            if not files:
                break
            stats=process_batch(conn,[f[0] for f in files],policies)
            batches+=1
            for i,key in enumerate(("files","hours","days","health")):
                totals[i]+=getattr(stats,key)
            LOG.info("GOLD | source=%s files=%s hours=%s days=%s health=%s",
                     source,stats.files,stats.hours,stats.days,stats.health)
        if args.max_batches is not None and batches>=args.max_batches:
            break
        if source=="backfill" and not historical_complete(conn):
            LOG.error("Not all historical files have completed Silver. Run Stage 3.1 first.")
            return 1
    LOG.info("SUMMARY | batches=%s files=%s hourly_refreshes=%s daily_refreshes=%s health_refreshes=%s",
             batches,*totals)
    return 0


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--source",choices=["backfill","live","all"],default="all")
    parser.add_argument("--batch-files",type=int,default=50)
    parser.add_argument("--max-batches",type=int)
    parser.add_argument("--watch",action="store_true")
    parser.add_argument("--poll-seconds",type=int,default=10)
    parser.add_argument("--policy",type=Path,default=DEFAULT_POLICY_PATH)
    parser.add_argument("--refresh-health",action="store_true",help="Reapply current health policy even without pending files")
    args=parser.parse_args()
    if args.batch_files<1 or args.poll_seconds<1 or (args.max_batches is not None and args.max_batches<1):
        parser.error("Limits must be positive")
    if args.watch and (args.source!="live" or args.max_batches is not None or args.refresh_health):
        parser.error("--watch requires --source live and no --max-batches or --refresh-health")
    if args.refresh_health and (args.source!="all" or args.max_batches is not None):
        parser.error("--refresh-health is a standalone operation")
    logging.basicConfig(level=logging.INFO,format="%(asctime)s | %(levelname)s | %(message)s")
    try:
        policies=load_policy(args.policy)
        with connect(ROOT) as conn:
            verify_and_lock(conn)
            if args.refresh_health:
                LOG.info("Health rows refreshed=%s",process_health_only(conn,policies))
                return 0
            if args.watch:
                while True:
                    if run_once(conn,args,policies):
                        return 1
                    time.sleep(args.poll_seconds)
            return run_once(conn,args,policies)
    except KeyboardInterrupt:
        LOG.info("Stopped safely. Committed Gold batches remain processed.")
        return 0
    except Exception as exc:
        LOG.error("%s: %s; uncommitted Gold files can be retried",type(exc).__name__,str(exc)[:1800])
        return 1


if __name__=="__main__":
    raise SystemExit(main())
