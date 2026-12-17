"""BRONZE layer — land raw data, append-only, with _ingested_at.

* MinIO  -> bronze.wildchat_raw   (file-based, tracked in meta.file_manifest)
* Source -> bronze.telemetry_raw  (incremental by src_id high-water mark)

Schema drift: unexpected columns in a MinIO file never break the load.
They are preserved row-by-row in `_extra_columns` (JSONB) and reported in
meta.file_manifest + the run's observability record. Missing expected
columns become NULL and are reported the same way.
"""
from __future__ import annotations

import io
import json
import logging

import pandas as pd
import psycopg2
import pyarrow.parquet as pq

from pipeline import config
from pipeline.connections import SourceUnavailable, list_objects, source_conn_with_retry
from pipeline.state import RunContext, get_watermark, set_watermark

log = logging.getLogger(__name__)

SUPPORTED_SUFFIXES = (".parquet", ".csv", ".csv.gz")


# ============================================================ MinIO -> Bronze
def _read_object(s3, key: str) -> tuple[pd.DataFrame, str]:
    body = s3.get_object(Bucket=config.S3_BUCKET, Key=key)["Body"].read()
    if key.endswith(".parquet"):
        return pq.read_table(io.BytesIO(body)).to_pandas(), "parquet"
    if key.endswith(".csv.gz"):
        return pd.read_csv(io.BytesIO(body), dtype=str, compression="gzip"), "csv"
    return pd.read_csv(io.BytesIO(body), dtype=str), "csv"


def conform_wildchat(df: pd.DataFrame) -> tuple[pd.DataFrame, list[str], list[str]]:
    """Map any incoming frame onto the bronze contract. Never raises on drift."""
    df = df.copy()
    df.columns = [str(c).strip().lower() for c in df.columns]
    df = df.loc[:, ~pd.Index(df.columns).duplicated()]

    expected = config.WILDCHAT_COLUMNS
    extras = [c for c in df.columns if c not in expected]
    missing = [c for c in expected if c not in df.columns]
    for c in missing:
        df[c] = None

    def as_text(s: pd.Series) -> pd.Series:
        s = s.astype("string").str.strip()
        return s.mask(s == "")

    out = pd.DataFrame({
        "conversation_hash": as_text(df["conversation_hash"]),
        "timestamp": pd.to_datetime(df["timestamp"], utc=True, errors="coerce"),
        "turn": pd.to_numeric(df["turn"], errors="coerce").round().astype("Int64"),
        "language": as_text(df["language"]),
        "country": as_text(df["country"]),
    })
    if extras:
        extra_df = df[extras].astype(object).where(df[extras].notna(), None)
        out["_extra_columns"] = [json.dumps(r, default=str) for r in extra_df.to_dict("records")]
    else:
        out["_extra_columns"] = None
    return out, extras, missing


def _copy_wildchat(cur, frame: pd.DataFrame, source_file: str) -> int:
    frame = frame.assign(_source_file=source_file)
    buf = io.StringIO()
    frame.to_csv(buf, index=False, header=False, date_format="%Y-%m-%d %H:%M:%S%z")
    buf.seek(0)
    cur.copy_expert(
        """COPY bronze.wildchat_raw
           (conversation_hash, "timestamp", turn, language, country, _extra_columns, _source_file)
           FROM STDIN WITH (FORMAT csv)""",
        buf,
    )
    return len(frame)


def ingest_wildchat(wh, s3, run: RunContext) -> int:
    """Load every not-yet-seen object (by key + ETag) from MinIO into bronze."""
    with wh.cursor() as cur:
        cur.execute("SELECT object_key, etag FROM meta.file_manifest")
        seen = {(k, e) for k, e in cur.fetchall()}

    new_objects = [o for o in list_objects(s3)
                   if (o["Key"], o["ETag"].strip('"')) not in seen and not o["Key"].endswith("/")]
    total = 0
    for obj in sorted(new_objects, key=lambda o: o["Key"]):
        key, etag = obj["Key"], obj["ETag"].strip('"')
        if not key.endswith(SUPPORTED_SUFFIXES):
            _manifest(wh, key, etag, None, 0, [], [], "FAILED", "unsupported file format")
            run.log(f"bronze.wildchat: skipped {key} (unsupported format)")
            continue
        try:
            raw, fmt = _read_object(s3, key)
            frame, extras, missing = conform_wildchat(raw)
            with wh.cursor() as cur:
                n = _copy_wildchat(cur, frame, key)
                _manifest_cur(cur, key, etag, fmt, n, extras, missing, "LOADED", None)
            wh.commit()
            total += n
            if extras or missing:
                run.schema_drift_files += 1
                run.log(f"SCHEMA DRIFT in {key}: extra={extras or '-'} missing={missing or '-'} "
                        f"-> extras kept in _extra_columns, load continued")
            log.info("bronze.wildchat: %s rows from %s", f"{n:,}", key)
        except Exception as exc:  # a bad file must never stop the pipeline
            wh.rollback()
            _manifest(wh, key, etag, None, 0, [], [], "FAILED", str(exc)[:500])
            run.log(f"bronze.wildchat: FAILED to load {key}: {exc}")
            log.exception("failed to load %s", key)
    if total:
        run.log(f"bronze.wildchat_raw +{total:,} rows from {len(new_objects)} file(s)")
    run.wildchat_rows_ingested += total
    return total


def _manifest_cur(cur, key, etag, fmt, n, extras, missing, status, error):
    cur.execute(
        """INSERT INTO meta.file_manifest
           (object_key, etag, file_format, rows_loaded, extra_columns, missing_columns, status, error)
           VALUES (%s,%s,%s,%s,%s,%s,%s,%s)
           ON CONFLICT (object_key, etag) DO UPDATE SET status = EXCLUDED.status, error = EXCLUDED.error""",
        (key, etag, fmt, n, extras, missing, status, error),
    )


def _manifest(wh, *args):
    with wh.cursor() as cur:
        _manifest_cur(cur, *args)
    wh.commit()


# ========================================================== Source -> Bronze
TELEMETRY_COLS = ("src_id, request_id, conversation_hash, routed_provider, input_tokens, "
                  "output_tokens, latency_ms, cost_usd, created_at")


def ingest_telemetry(wh, run: RunContext) -> int:
    """Copy new source rows (src_id > watermark) into bronze in chunks.

    Each chunk is written + watermark-advanced in ONE warehouse transaction,
    so a crash or a source outage mid-way never loses or double-loads rows.
    Raises SourceUnavailable if the source cannot be reached after retries.
    """
    src = source_conn_with_retry(events=run.events)
    total = 0
    try:
        while True:
            with wh.cursor() as w:
                wm = get_watermark(w, "source_telemetry_src_id")
            with src.cursor() as s:
                s.execute(
                    """SELECT max(src_id) FROM (
                           SELECT src_id FROM public.source_telemetry
                           WHERE src_id > %s ORDER BY src_id LIMIT %s) x""",
                    (wm, config.TELEMETRY_CHUNK_ROWS),
                )
                hi = s.fetchone()[0]
                if hi is None:
                    break
                buf = io.StringIO()
                s.copy_expert(
                    f"""COPY (SELECT src_id, request_id::text, conversation_hash, routed_provider,
                                     input_tokens, output_tokens, latency_ms, cost_usd, created_at
                              FROM public.source_telemetry
                              WHERE src_id > {int(wm)} AND src_id <= {int(hi)}
                              ORDER BY src_id) TO STDOUT WITH (FORMAT csv)""",
                    buf,
                )
            src.commit()
            buf.seek(0)
            with wh.cursor() as w:
                w.copy_expert(f"COPY bronze.telemetry_raw ({TELEMETRY_COLS}) FROM STDIN WITH (FORMAT csv)", buf)
                n = w.rowcount
                set_watermark(w, "source_telemetry_src_id", hi)
            wh.commit()
            total += n
            log.info("bronze.telemetry: +%s rows (src_id <= %s)", f"{n:,}", hi)
    except (psycopg2.OperationalError, psycopg2.InterfaceError) as exc:
        wh.rollback()
        run.telemetry_rows_ingested += total
        raise SourceUnavailable(f"source connection lost mid-extract after {total:,} rows: {exc}") from exc
    finally:
        try:
            src.close()
        except Exception:
            pass
    if total:
        run.log(f"bronze.telemetry_raw +{total:,} rows")
    run.telemetry_rows_ingested += total
    return total
