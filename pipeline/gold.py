"""GOLD layer — business aggregates + observability record.

Gold tables are rebuilt from silver inside ONE transaction (DELETE + INSERT).
Thanks to PostgreSQL MVCC, the dashboard keeps reading the previous version
until COMMIT — it never sees an empty or half-written table. If anything
fails, the transaction rolls back and the old Gold data is preserved.
"""
from __future__ import annotations

import json
import logging
from datetime import datetime, timezone

from pipeline import config
from pipeline.state import RunContext

log = logging.getLogger(__name__)


def gold_is_empty(wh) -> bool:
    with wh.cursor() as cur:
        cur.execute("SELECT NOT EXISTS (SELECT 1 FROM gold.obj1_avg_latency)")
        return bool(cur.fetchone()[0])


def refresh_gold(wh, run: RunContext) -> None:
    with wh.cursor() as cur:
        cur.execute("DELETE FROM gold.obj1_avg_latency")
        cur.execute(
            """
            INSERT INTO gold.obj1_avg_latency
                (routed_provider, turn_depth_bucket, avg_latency_ms, request_count, refreshed_at)
            SELECT routed_provider, turn_depth_bucket, round(avg(latency_ms), 2), count(*), now()
            FROM silver.llm_requests_clean
            GROUP BY routed_provider, turn_depth_bucket
            """
        )
        cur.execute("DELETE FROM gold.obj2_daily_spend")
        cur.execute(
            """
            INSERT INTO gold.obj2_daily_spend
                (date, language_group, total_cost_usd, request_count, total_tokens, refreshed_at)
            SELECT request_date, language_group, round(sum(cost_usd), 4), count(*), sum(total_tokens), now()
            FROM silver.llm_requests_clean
            GROUP BY request_date, language_group
            """
        )
    wh.commit()
    run.gold_refreshed = True
    run.log("gold.obj1_avg_latency + gold.obj2_daily_spend refreshed")


# ------------------------------------------------------------- observability
def _pct(part: int, whole: int) -> float | None:
    return round(100.0 * part / whole, 2) if whole else None


def layer_counts(wh) -> dict:
    with wh.cursor() as cur:
        cur.execute(
            """SELECT (SELECT count(*) FROM bronze.wildchat_raw),
                      (SELECT count(*) FROM bronze.telemetry_raw),
                      (SELECT count(*) FROM silver.conversations),
                      (SELECT count(*) FROM silver.llm_requests_clean),
                      (SELECT count(*) FROM silver.orphan_telemetry),
                      (SELECT count(*) FROM gold.obj1_avg_latency),
                      (SELECT count(*) FROM gold.obj2_daily_spend)"""
        )
        r = cur.fetchone()
    keys = ["bronze_wildchat_count", "bronze_telemetry_count", "silver_conversations_count",
            "silver_requests_count", "orphan_backlog_count", "gold_obj1_rows", "gold_obj2_rows"]
    return dict(zip(keys, r))


def write_observability(wh, run: RunContext, message: str) -> dict:
    counts = {}
    try:
        counts = layer_counts(wh)
    except Exception as exc:  # counts are nice-to-have
        wh.rollback()
        run.log(f"could not collect layer counts: {exc}")

    dup_pct = _pct(run.duplicate_rows, run.batch_rows_evaluated - run.invalid_rows)
    null_pct = _pct(run.null_rows, run.batch_rows_evaluated)
    batch_mean = run.batch_mean_latency_ms
    base = run.baseline_mean_latency_ms
    drift = round(100.0 * (batch_mean - base) / base, 2) if (batch_mean is not None and base) else None

    record = dict(
        run_id=run.run_id,
        run_started_at=run.started_at,
        run_finished_at=datetime.now(timezone.utc),
        duration_s=round((datetime.now(timezone.utc) - run.started_at).total_seconds(), 2),
        status=run.status,
        source_db_status=run.source_db_status,
        wildchat_rows_ingested=run.wildchat_rows_ingested,
        telemetry_rows_ingested=run.telemetry_rows_ingested,
        silver_rows_inserted=run.silver_rows_inserted + run.orphans_resolved,
        batch_rows_evaluated=run.batch_rows_evaluated,
        duplicate_rows=run.duplicate_rows,
        duplicate_pct=dup_pct,
        null_rows=run.null_rows,
        null_pct=null_pct,
        invalid_rows=run.invalid_rows,
        orphan_rows=run.orphan_rows,
        schema_drift_files=run.schema_drift_files,
        batch_mean_latency_ms=round(batch_mean, 2) if batch_mean is not None else None,
        baseline_mean_latency_ms=round(base, 2) if base is not None else None,
        latency_drift_pct=drift,
        duplicate_alert=bool(dup_pct is not None and dup_pct > config.DUPLICATE_ALERT_PCT),
        latency_drift_alert=bool(drift is not None and abs(drift) > config.LATENCY_DRIFT_ALERT_PCT),
        gold_refreshed=run.gold_refreshed,
        message=message,
        events=json.dumps(run.events),
        **counts,
    )
    cols = list(record)
    with wh.cursor() as cur:
        cur.execute(
            f"INSERT INTO gold.observability_metrics ({', '.join(cols)}) "
            f"VALUES ({', '.join(['%s'] * len(cols))})",
            [record[c] for c in cols],
        )
    wh.commit()
    return record
