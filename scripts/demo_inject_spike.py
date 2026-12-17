#!/usr/bin/env python
"""LIVE DEMO — inject 5,000 new HIGH-TOKEN GERMAN requests into the source DB.

What you should see on http://localhost:8501 within ~1 poll interval:
  * Business Objectives -> "Latest day" spend: the German bar jumps
  * Business Objectives -> Obj 1 latency bars rise (long German documents)
  * Pipeline Observability -> new run with +5,000 rows and a LATENCY DRIFT alert
  * with --dup-rate 0.1 also a DUPLICATE RATE alert (> 5%)

Usage
    python scripts/demo_inject_spike.py
    python scripts/demo_inject_spike.py --rows 5000 --dup-rate 0.1
"""
from __future__ import annotations

import argparse
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

import numpy as np
import pandas as pd

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from pipeline import config, synth  # noqa: E402
from pipeline.connections import source_conn_with_retry, warehouse_conn  # noqa: E402


def german_conversations(n: int) -> pd.DataFrame:
    """Real German conversation hashes, so the spike joins in Silver."""
    with warehouse_conn() as wh, wh.cursor() as cur:
        cur.execute(
            """SELECT conversation_hash, turn FROM silver.conversations
               WHERE language_group = 'German' ORDER BY random() LIMIT %s""",
            (n,),
        )
        rows = cur.fetchall()
    if not rows:
        raise SystemExit("No German conversations in silver yet — let the orchestrator finish its first run.")
    return pd.DataFrame(rows, columns=["conversation_hash", "turn"])


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--rows", type=int, default=5000)
    ap.add_argument("--dup-rate", type=float, default=0.0, help="also inject duplicates, e.g. 0.1")
    args = ap.parse_args()

    rng = np.random.default_rng(int(time.time()))
    pool = german_conversations(args.rows)
    n_unique = args.rows - int(args.rows * args.dup_rate)
    conv = pool.iloc[rng.integers(0, len(pool), n_unique)].reset_index(drop=True)
    now = pd.Timestamp.now(tz="UTC")
    created = pd.Series(now - pd.to_timedelta(rng.uniform(0, 30, n_unique), unit="s"))

    df = synth.build_requests(rng, conv, created, heavy=True)
    if args.rows > n_unique:
        df = pd.concat([df, df.iloc[rng.integers(0, n_unique, args.rows - n_unique)]], ignore_index=True)

    conn = source_conn_with_retry()
    loaded = synth.copy_to_source(conn, df)
    conn.close()

    t = datetime.now(timezone.utc).astimezone()
    print(f"""
  Injected {loaded:,} German high-token requests at {t:%H:%M:%S}
    distinct conversations : {conv['conversation_hash'].nunique():,}
    duplicates             : {loaded - n_unique:,}
    mean input / output    : {df.input_tokens.mean():,.0f} / {df.output_tokens.mean():,.0f} tokens
    mean latency           : {df.latency_ms.mean():,.0f} ms
    total cost             : ${df.cost_usd.sum():,.2f}

  The orchestrator polls every {config.POLL_INTERVAL_SECONDS}s and the dashboard refreshes every
  {config.DASHBOARD_REFRESH_SECONDS}s -> watch http://localhost:8501 (expect it by ~{t + pd.Timedelta(seconds=config.POLL_INTERVAL_SECONDS + config.DASHBOARD_REFRESH_SECONDS):%H:%M:%S}).
""")


if __name__ == "__main__":
    main()
