#!/usr/bin/env python
"""LIVE DEMO — schema drift in MinIO. The pipeline must NOT crash.

Uploads three files to s3://wildchat-raw/wildchat/drift/:
  1. drift-<ts>.parquet  — all expected columns + 2 UNEXPECTED ones
                           (sentiment_score, client_app)
  2. drift-<ts>.csv      — an UNEXPECTED column (toxicity_flag), a MISSING one
                           (country) and shuffled / UPPER-CASE headers
  3. corrupt-<ts>.parquet (with --corrupt) — garbage bytes; must be marked
                           FAILED in meta.file_manifest while the run goes on

Afterwards check:
  * dashboard -> Pipeline Observability -> "Schema drift log"
  * SQL: SELECT object_key, extra_columns, missing_columns, status FROM meta.file_manifest
         WHERE object_key LIKE '%drift%' OR object_key LIKE '%corrupt%';
  * SQL: SELECT _extra_columns FROM bronze.wildchat_raw WHERE _extra_columns IS NOT NULL LIMIT 5;
"""
from __future__ import annotations

import argparse
import hashlib
import io
import sys
import time
from pathlib import Path

import numpy as np
import pandas as pd

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from pipeline import config  # noqa: E402
from pipeline.connections import ensure_bucket, s3_client  # noqa: E402


def frame(n: int, rng, tag: str) -> pd.DataFrame:
    return pd.DataFrame({
        "conversation_hash": [hashlib.md5(f"{tag}-{i}".encode()).hexdigest() for i in range(n)],
        "timestamp": pd.Timestamp.now(tz="UTC").floor("s"),
        "turn": rng.integers(1, 9, n),
        "language": rng.choice(["English", "German", "French"], n, p=[0.6, 0.3, 0.1]),
        "country": rng.choice(["Germany", "United States", "Austria"], n),
    })


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--rows", type=int, default=2000)
    ap.add_argument("--corrupt", action="store_true", help="also upload an unreadable file")
    args = ap.parse_args()

    s3 = s3_client()
    ensure_bucket(s3)
    ts = int(time.time())
    rng = np.random.default_rng(ts)
    prefix = f"{config.S3_PREFIX}drift/"

    # 1) Parquet with extra columns
    pq_df = frame(args.rows, rng, f"drift-pq-{ts}")
    pq_df["sentiment_score"] = rng.uniform(-1, 1, len(pq_df)).round(3)
    pq_df["client_app"] = rng.choice(["web", "ios", "android"], len(pq_df))
    buf = io.BytesIO()
    pq_df.to_parquet(buf, index=False)
    s3.put_object(Bucket=config.S3_BUCKET, Key=f"{prefix}drift-{ts}.parquet", Body=buf.getvalue())
    print(f"uploaded {prefix}drift-{ts}.parquet  (+ sentiment_score, client_app)")

    # 2) CSV: extra column, missing column, different header casing/order
    csv_df = frame(args.rows, rng, f"drift-csv-{ts}").drop(columns=["country"])
    csv_df["toxicity_flag"] = rng.random(len(csv_df)) < 0.02
    csv_df = csv_df[["language", "turn", "conversation_hash", "timestamp", "toxicity_flag"]]
    csv_df.columns = ["Language", "TURN", "conversation_hash", " Timestamp ", "toxicity_flag"]
    s3.put_object(Bucket=config.S3_BUCKET, Key=f"{prefix}drift-{ts}.csv",
                  Body=csv_df.to_csv(index=False).encode())
    print(f"uploaded {prefix}drift-{ts}.csv      (+ toxicity_flag, - country, messy headers)")

    # 3) optional corrupt file
    if args.corrupt:
        s3.put_object(Bucket=config.S3_BUCKET, Key=f"{prefix}corrupt-{ts}.parquet", Body=b"not a parquet file")
        print(f"uploaded {prefix}corrupt-{ts}.parquet (garbage bytes)")

    print("\nWatch the orchestrator logs:  docker compose logs -f orchestrator")


if __name__ == "__main__":
    main()
