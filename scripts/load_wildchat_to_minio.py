#!/usr/bin/env python
"""SOURCE 1 — pull 1,000,000 rows of REAL WildChat metadata into MinIO as Parquet.

Only five lightweight columns are read:
    conversation_hash, timestamp, turn, language, country
The huge `conversation` text arrays are never downloaded: Parquet is columnar,
so the reader fetches just those column chunks (≈30–60 MB on disk in total).

Row-count note (verified on the dataset card): the current public
`allenai/WildChat-1M` split holds 837,989 conversations (toxic ones were
removed in 2024). To reach 1,000,000 REAL rows the script tops up from
`allenai/WildChat-4.8M` (same schema, ungated), taking only conversations
NEWER than the last WildChat-1M timestamp so nothing is double counted.

Usage
    python scripts/load_wildchat_to_minio.py                 # real data (needs internet)
    python scripts/load_wildchat_to_minio.py --force         # re-upload
    python scripts/load_wildchat_to_minio.py --mock          # OFFLINE test data (synthetic!)
"""
from __future__ import annotations

import argparse
import hashlib
import io
import logging
import os
import sys
import time
from pathlib import Path

import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from pipeline import config  # noqa: E402
from pipeline.connections import ensure_bucket, list_objects, s3_client  # noqa: E402

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s | %(message)s")
log = logging.getLogger("load_wildchat")

COLUMNS = config.WILDCHAT_COLUMNS
SCHEMA = pa.schema([
    ("conversation_hash", pa.string()),
    ("timestamp", pa.timestamp("us", tz="UTC")),
    ("turn", pa.int32()),
    ("language", pa.string()),
    ("country", pa.string()),
])
DEFAULT_DATASETS = "allenai/WildChat-1M,allenai/WildChat-4.8M"


# ------------------------------------------------------------------ writers --
class PartWriter:
    """Buffers rows and uploads `part-XXXXX.parquet` objects of N rows each."""

    def __init__(self, s3, rows_per_file: int, target: int):
        self.s3, self.rows_per_file, self.target = s3, rows_per_file, target
        self.buf: list[pd.DataFrame] = []
        self.buffered = 0
        self.written = 0
        self.part = 0
        self.bytes = 0

    @property
    def remaining(self) -> int:
        return self.target - self.written - self.buffered

    def add(self, df: pd.DataFrame) -> None:
        df = df.iloc[: max(0, self.remaining)]
        if df.empty:
            return
        self.buf.append(df)
        self.buffered += len(df)
        while self.buffered >= self.rows_per_file:
            self._flush(self.rows_per_file)

    def close(self) -> None:
        if self.buffered:
            self._flush(self.buffered)

    def _flush(self, n: int) -> None:
        df = pd.concat(self.buf, ignore_index=True)
        chunk, rest = df.iloc[:n], df.iloc[n:]
        self.buf, self.buffered = ([rest] if len(rest) else []), len(rest)
        table = pa.Table.from_pandas(chunk, schema=SCHEMA, preserve_index=False)
        sink = io.BytesIO()
        pq.write_table(table, sink, compression="zstd")
        key = f"{config.S3_PREFIX}part-{self.part:05d}.parquet"
        self.s3.put_object(Bucket=config.S3_BUCKET, Key=key, Body=sink.getvalue())
        self.part += 1
        self.written += len(chunk)
        self.bytes += sink.tell()
        log.info("uploaded s3://%s/%s  (%s rows, %.1f MB, total %s)", config.S3_BUCKET, key,
                 f"{len(chunk):,}", sink.tell() / 1e6, f"{self.written:,}")


def normalise(batch: dict | pd.DataFrame) -> pd.DataFrame:
    df = pd.DataFrame(batch)
    for c in COLUMNS:
        if c not in df:
            df[c] = None
    df = df[COLUMNS]
    df["timestamp"] = pd.to_datetime(df["timestamp"], utc=True, errors="coerce")
    df["turn"] = pd.to_numeric(df["turn"], errors="coerce").astype("Int32")
    return df


# ------------------------------------------------------------ HF readers ----
def iter_hf_datasets(name: str, batch_size: int = 50_000):
    """Primary path: Hugging Face `datasets` in streaming mode with column projection."""
    from datasets import load_dataset

    ds = load_dataset(name, split="train", streaming=True, columns=COLUMNS,
                      token=os.getenv("HF_TOKEN") or None)
    for batch in ds.iter(batch_size=batch_size):
        yield normalise(batch)


def iter_hf_pyarrow(name: str):
    """Fallback path: read the Hub parquet files directly, column-projected."""
    from huggingface_hub import HfFileSystem

    fs = HfFileSystem(token=os.getenv("HF_TOKEN") or None)
    files = sorted(fs.glob(f"datasets/{name}/data/*.parquet"))
    if not files:  # datasets without a data/ folder: use the auto-converted branch
        files = sorted(fs.glob(f"datasets/{name}@refs%2Fconvert%2Fparquet/default/train/*.parquet"))
    log.info("%s: %d parquet files", name, len(files))
    for path in files:
        with fs.open(path, "rb", block_size=4 * 1024 * 1024) as fh:
            pf = pq.ParquetFile(fh)
            cols = [c for c in COLUMNS if c in pf.schema_arrow.names]
            for rb in pf.iter_batches(batch_size=50_000, columns=cols):
                yield normalise(rb.to_pandas())


def pull_real(writer: PartWriter, datasets: list[str], engine: str, cutoff=None) -> None:
    # cutoff: rows from later datasets must be newer than everything already taken
    for i, name in enumerate(datasets):
        rows_before = writer.written + writer.buffered
        if writer.remaining <= 0:
            break
        log.info("reading %s (engine=%s, need %s more rows%s)", name, engine, f"{writer.remaining:,}",
                 f", newer than {cutoff}" if cutoff is not None else "")
        reader = iter_hf_datasets if engine == "datasets" else iter_hf_pyarrow
        try:
            batches = reader(name)
            max_ts = cutoff
            for df in batches:
                if cutoff is not None:
                    df = df[df["timestamp"] > cutoff]
                if df.empty:
                    continue
                bmax = df["timestamp"].max()
                max_ts = bmax if max_ts is None or bmax > max_ts else max_ts
                writer.add(df)
                if writer.remaining <= 0:
                    break
            cutoff = max_ts
        except Exception as exc:
            if engine == "datasets" and writer.written + writer.buffered == rows_before:
                log.warning("`datasets` streaming failed for %s (%s) — falling back to pyarrow reader", name, exc)
                return pull_real(writer, datasets[i:], engine="pyarrow", cutoff=cutoff)
            raise


# ------------------------------------------------------------- mock data ----
def pull_mock(writer: PartWriter, seed: int = 7) -> None:
    """OFFLINE ONLY: WildChat-shaped synthetic metadata, for CI/air-gapped testing."""
    log.warning("MOCK MODE — generating synthetic WildChat-like metadata (NOT real data)")
    rng = np.random.default_rng(seed)
    langs = ["English", "Chinese", "Russian", "German", "French", "Spanish", "Portuguese", "Arabic", "Japanese"]
    lang_p = [0.50, 0.17, 0.12, 0.04, 0.04, 0.04, 0.03, 0.03, 0.03]
    countries = ["United States", "China", "Russia", "Germany", "United Kingdom", "France", "India", "Brazil"]
    start = pd.Timestamp("2023-04-09", tz="UTC").value // 10**9
    end = pd.Timestamp("2024-04-30", tz="UTC").value // 10**9
    while writer.remaining > 0:
        n = min(100_000, writer.remaining)
        base = writer.written + writer.buffered
        hashes = [hashlib.md5(f"mock-{seed}-{base + i}".encode()).hexdigest() for i in range(n)]
        turns = np.minimum(rng.geometric(0.45, n), 40)
        df = pd.DataFrame({
            "conversation_hash": hashes,
            "timestamp": pd.to_datetime(rng.integers(start, end, n), unit="s", utc=True),
            "turn": turns.astype("int32"),
            "language": rng.choice(langs, n, p=lang_p),
            "country": rng.choice(countries, n),
        })
        writer.add(df)


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--target-rows", type=int, default=int(os.getenv("WILDCHAT_TARGET_ROWS", "1000000")))
    ap.add_argument("--rows-per-file", type=int, default=100_000)
    ap.add_argument("--datasets", default=os.getenv("WILDCHAT_DATASETS", DEFAULT_DATASETS),
                    help="comma-separated HF dataset ids, used in order until target is reached")
    ap.add_argument("--engine", choices=["datasets", "pyarrow"], default="datasets")
    ap.add_argument("--force", action="store_true", help="upload even if parts already exist")
    ap.add_argument("--mock", action="store_true", help="offline synthetic data (testing only)")
    args = ap.parse_args()

    s3 = s3_client()
    ensure_bucket(s3)
    existing = [o for o in list_objects(s3) if o["Key"].split("/")[-1].startswith("part-")]
    if existing and not args.force:
        log.info("%d part files already in s3://%s/%s — nothing to do (use --force to re-upload)",
                 len(existing), config.S3_BUCKET, config.S3_PREFIX)
        return

    t0 = time.time()
    writer = PartWriter(s3, args.rows_per_file, args.target_rows)
    if args.mock:
        pull_mock(writer)
    else:
        pull_real(writer, [d.strip() for d in args.datasets.split(",") if d.strip()], args.engine)
    writer.close()
    log.info("DONE: %s rows in %d files, %.1f MB in MinIO, %.0fs",
             f"{writer.written:,}", writer.part, writer.bytes / 1e6, time.time() - t0)
    if writer.written < args.target_rows:
        log.warning("only %s rows available from %s (target %s)", f"{writer.written:,}",
                    args.datasets, f"{args.target_rows:,}")


if __name__ == "__main__":
    main()
