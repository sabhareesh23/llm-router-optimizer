#!/usr/bin/env python
"""Orchestrator — polls every POLL_INTERVAL_SECONDS (default 60) and runs

    MinIO ──► bronze.wildchat_raw ─┐
                                   ├─► silver ─► gold ─► observability
    Source PG ─► bronze.telemetry_raw ┘

Robustness rules
  * Source PostgreSQL down  -> retry with backoff, then mark run DEGRADED,
                               skip that extract, still process what we have.
                               Gold is only rebuilt when silver changed, and
                               always transactionally, so it is never lost.
  * MinIO down / bad file   -> DEGRADED / file marked FAILED, run continues.
  * Warehouse down          -> run FAILED, loop keeps going and retries later.
  * Two orchestrators       -> PostgreSQL advisory lock, second one skips.

Usage:  python orchestrator.py            # loop forever
        python orchestrator.py --once     # single run (handy for testing)
"""
from __future__ import annotations

import argparse
import logging
import signal
import sys
import time

from pipeline import bronze, config, gold, silver
from pipeline.connections import SourceUnavailable, ensure_bucket, s3_client, warehouse_conn
from pipeline.state import RunContext, sync_pricing

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)-7s %(name)s | %(message)s",
    stream=sys.stdout,
)
log = logging.getLogger("orchestrator")

ADVISORY_LOCK_ID = 774_211  # any constant; one orchestrator at a time
_stop = False


def _handle_stop(signum, _frame):
    global _stop
    _stop = True
    log.info("received signal %s — finishing current run, then exiting", signum)


def run_once() -> RunContext:
    run = RunContext()
    log.info("──── run %s started ────", run.run_id[:8])

    try:
        wh = warehouse_conn()
    except Exception as exc:
        run.failed = True
        log.error("warehouse unreachable, skipping run: %s", exc)
        return run

    try:
        with wh.cursor() as cur:
            cur.execute("SELECT pg_try_advisory_lock(%s)", (ADVISORY_LOCK_ID,))
            if not cur.fetchone()[0]:
                log.warning("another orchestrator holds the lock — skipping this tick")
                return run
        wh.commit()
        sync_pricing(wh)

        # ---------------- BRONZE 1: MinIO (real WildChat metadata) ----------
        try:
            s3 = s3_client()
            ensure_bucket(s3, wait_seconds=15)
            bronze.ingest_wildchat(wh, s3, run)
        except Exception as exc:
            wh.rollback()
            run.degraded_reasons.append("minio")
            run.log(f"MinIO unavailable — skipped object ingest ({exc.__class__.__name__}: {exc})")
            log.warning("MinIO stage degraded: %s", exc)

        # ---------------- BRONZE 2: source PostgreSQL (telemetry) -----------
        try:
            bronze.ingest_telemetry(wh, run)
        except SourceUnavailable as exc:
            run.source_db_status = "DOWN"
            run.degraded_reasons.append("source_db")
            run.log(f"SOURCE DB OFFLINE — graceful degradation, existing Gold preserved ({exc})")
            log.warning("source DB degraded: %s", exc)

        # ---------------- SILVER ---------------------------------------------
        silver.merge_conversations(wh, run)
        silver.merge_requests(wh, run)
        silver.resolve_orphans(wh, run)

        # ---------------- GOLD -----------------------------------------------
        changed = run.silver_rows_inserted + run.orphans_resolved > 0
        if changed or gold.gold_is_empty(wh):
            gold.refresh_gold(wh, run)
        else:
            run.log("gold unchanged (no new silver rows)")

    except Exception as exc:
        run.failed = True
        try:
            wh.rollback()
        except Exception:
            pass
        run.log(f"RUN FAILED: {exc.__class__.__name__}: {exc}")
        log.exception("run failed")

    # ---------------- OBSERVABILITY (always attempted) ----------------------
    try:
        msg = {
            "SUCCESS": "pipeline completed",
            "NO_NEW_DATA": "no new data; gold untouched",
            "DEGRADED": f"degraded: {', '.join(run.degraded_reasons)} unavailable; gold preserved",
            "FAILED": "run failed; previous gold preserved (transaction rolled back)",
        }[run.status]
        rec = gold.write_observability(wh, run, msg)
        log.info(
            "run %s %s in %.1fs | wildchat +%s telemetry +%s silver +%s | dup %s%% null %s%% drift %s%%",
            run.run_id[:8], rec["status"], rec["duration_s"],
            f"{rec['wildchat_rows_ingested']:,}", f"{rec['telemetry_rows_ingested']:,}",
            f"{rec['silver_rows_inserted']:,}", rec["duplicate_pct"], rec["null_pct"],
            rec["latency_drift_pct"],
        )
        if rec["duplicate_alert"]:
            log.warning("ALERT duplicate rate %.2f%% > %.1f%%", rec["duplicate_pct"], config.DUPLICATE_ALERT_PCT)
        if rec["latency_drift_alert"]:
            log.warning("ALERT latency drift %.2f%% > ±%.1f%%", rec["latency_drift_pct"],
                        config.LATENCY_DRIFT_ALERT_PCT)
    except Exception as exc:
        log.error("could not write observability record: %s", exc)
    finally:
        try:
            with wh.cursor() as cur:
                cur.execute("SELECT pg_advisory_unlock(%s)", (ADVISORY_LOCK_ID,))
            wh.commit()
            wh.close()
        except Exception:
            pass
    return run


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--once", action="store_true", help="run a single cycle and exit")
    args = parser.parse_args()

    signal.signal(signal.SIGTERM, _handle_stop)
    signal.signal(signal.SIGINT, _handle_stop)

    if args.once:
        run = run_once()
        sys.exit(1 if run.status == "FAILED" else 0)

    log.info("orchestrator started — polling every %ss", config.POLL_INTERVAL_SECONDS)
    while not _stop:
        tick = time.monotonic()
        run_once()
        # start-to-start scheduling: a long run does not push the next tick back
        while not _stop and time.monotonic() - tick < config.POLL_INTERVAL_SECONDS:
            time.sleep(0.5)
    log.info("orchestrator stopped")


if __name__ == "__main__":
    main()
