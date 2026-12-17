#!/usr/bin/env python
"""SOURCE 2 — generate 1,000,000+ synthetic router-telemetry rows in PostgreSQL.

Every row references a REAL conversation_hash read back from the WildChat
Parquet files in MinIO, so the two sources join on conversation_hash.

Built-in, configurable data-quality issues (so Silver has real work to do):
  --dup-rate      share of duplicate deliveries (same request_id twice)  [1.5%]
  --null-rate     share of rows with NULL latency_ms                     [0.5%]
  --null-cost     share of rows with NULL cost_usd (imputed in Silver)   [0.3%]
  --messy-rate    share of rows with messy provider names ' gpt ', ...   [1.0%]

Usage
    python scripts/generate_telemetry.py                    # 1,050,000 rows
    python scripts/generate_telemetry.py --rows 2000000
    python scripts/generate_telemetry.py --reset            # truncate & regenerate
"""
from __future__ import annotations

import argparse
import io
import logging
import os
import sys
import time
from pathlib import Path

import numpy as np
import pandas as pd
import pyarrow.parquet as pq

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from pipeline import config, synth  # noqa: E402
from pipeline.connections import list_objects, s3_client, source_conn_with_retry  # noqa: E402

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s | %(message)s")
log = logging.getLogger("generate_telemetry")


def load_conversations(s3) -> pd.DataFrame:
    frames = []
    for obj in list_objects(s3):
        if not obj["Key"].endswith(".parquet"):
            continue
        body = s3.get_object(Bucket=config.S3_BUCKET, Key=obj["Key"])["Body"].read()
        pf = pq.ParquetFile(io.BytesIO(body))
        cols = [c for c in ("conversation_hash", "timestamp", "turn") if c in pf.schema_arrow.names]
        frames.append(pf.read(columns=cols).to_pandas())
    if not frames:
        raise SystemExit("No Parquet files in MinIO — run scripts/load_wildchat_to_minio.py first.")
    df = pd.concat(frames, ignore_index=True).dropna(subset=["conversation_hash"])
    df = df.drop_duplicates("conversation_hash").reset_index(drop=True)
    log.info("loaded %s distinct conversations from MinIO", f"{len(df):,}")
    return df


def reset_warehouse_telemetry() -> None:
    """Empty every warehouse table built from telemetry and rewind its watermarks.

    WildChat layers (bronze.wildchat_raw, silver.conversations) are kept, so the
    1M real rows don't need to be downloaded again.
    """
    from pipeline.connections import warehouse_conn

    with warehouse_conn() as wh, wh.cursor() as cur:
        cur.execute("""TRUNCATE bronze.telemetry_raw, silver.llm_requests_clean, silver.orphan_telemetry,
                                gold.obj1_avg_latency, gold.obj2_daily_spend, gold.observability_metrics
                       RESTART IDENTITY""")
        cur.execute("""UPDATE meta.watermarks SET value = 0, updated_at = now()
                       WHERE name IN ('source_telemetry_src_id', 'bronze_telemetry_id')""")
    log.warning("warehouse telemetry layers emptied (WildChat layers kept)")


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--rows", type=int, default=int(os.getenv("TELEMETRY_ROWS", "1050000")))
    ap.add_argument("--dup-rate", type=float, default=0.015)
    ap.add_argument("--null-rate", type=float, default=0.005)
    ap.add_argument("--null-cost", type=float, default=0.003)
    ap.add_argument("--messy-rate", type=float, default=0.01)
    ap.add_argument("--seed", type=int, default=42)
    ap.add_argument("--reset", action="store_true",
                    help="TRUNCATE source_telemetry AND the warehouse telemetry layers first "
                         "(stop the orchestrator before using this)")
    ap.add_argument("--timeline", choices=["stretch", "shift", "original"], default="stretch",
                    help="stretch: spread requests from the first WildChat date up to today (no gaps, default); "
                         "shift: move all dates forward so the newest is today; "
                         "original: keep the 2023-2024 WildChat dates")
    args = ap.parse_args()

    conn = source_conn_with_retry()
    with conn.cursor() as cur:
        if args.reset:
            cur.execute("TRUNCATE public.source_telemetry RESTART IDENTITY")
            conn.commit()
            log.warning("source_telemetry truncated")
            reset_warehouse_telemetry()
        cur.execute("SELECT count(*) FROM public.source_telemetry")
        existing = cur.fetchone()[0]
    if existing >= args.rows:
        log.info("source_telemetry already has %s rows (>= %s) — nothing to do", f"{existing:,}", f"{args.rows:,}")
        return

    t0 = time.time()
    rng = np.random.default_rng(args.seed)
    conv = load_conversations(s3_client())

    n_unique = args.rows - int(args.rows * args.dup_rate)
    # every conversation gets >= 1 request (if rows allow), the rest are repeat requests
    idx = rng.permutation(len(conv))[:n_unique]
    if n_unique > len(conv):
        idx = np.concatenate([idx, rng.integers(0, len(conv), n_unique - len(conv))])
    picked = conv.iloc[idx].reset_index(drop=True)

    # requests happen during the conversation, i.e. shortly before its last turn
    ts = pd.to_datetime(picked["timestamp"], utc=True).fillna(pd.Timestamp("2024-01-01", tz="UTC"))
    turns = picked["turn"].fillna(1).clip(lower=1).to_numpy(dtype=float)
    created = ts - pd.to_timedelta(rng.uniform(0, 90, len(picked)) * turns, unit="s")

    # TIMELINE: WildChat conversations happened 2023-2024; the telemetry is synthetic,
    # so we let the simulated router run continuously from the first conversation
    # up to TODAY. Order between requests is preserved; WildChat's own timestamps
    # are never changed.
    now = pd.Timestamp.now(tz="UTC").floor("min")
    if args.timeline == "stretch":
        t0_, t1_ = created.min(), created.max()
        frac = (created - t0_) / (t1_ - t0_)
        created = t0_ + frac * (now - t0_)
    elif args.timeline == "shift":
        created = created + pd.Timedelta(days=(now - created.max()).days)
    log.info("timeline=%s -> telemetry from %s to %s", args.timeline,
             f"{created.min():%Y-%m-%d}", f"{created.max():%Y-%m-%d}")
    df = synth.build_requests(rng, picked, created)

    # ---- inject realistic data-quality problems ---------------------------
    n = len(df)
    df["latency_ms"] = df["latency_ms"].astype(object)
    df["cost_usd"] = df["cost_usd"].astype(object)
    df.loc[rng.random(n) < args.null_rate, "latency_ms"] = None
    df.loc[rng.random(n) < args.null_cost, "cost_usd"] = None
    messy = np.flatnonzero(rng.random(n) < args.messy_rate)
    df.loc[messy, "routed_provider"] = [rng.choice(synth.MESSY_VARIANTS[p]) for p in df.loc[messy, "routed_provider"]]
    dups = df.iloc[rng.integers(0, n, args.rows - n)]
    df = pd.concat([df, dups], ignore_index=True)
    df = df.iloc[rng.permutation(len(df))].reset_index(drop=True)  # duplicates arrive out of order
    log.info("generated %s rows (%s duplicates, %.1fs) — loading into PostgreSQL ...",
             f"{len(df):,}", f"{len(dups):,}", time.time() - t0)

    loaded = synth.copy_to_source(conn, df)
    conn.close()
    log.info("DONE: %s rows in source_telemetry in %.0fs", f"{loaded:,}", time.time() - t0)


if __name__ == "__main__":
    main()
