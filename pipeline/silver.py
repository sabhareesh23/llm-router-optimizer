"""SILVER layer — clean, standardise, deduplicate, join.

1. silver.conversations       one row per conversation_hash (latest wins),
                              language -> English | German | Other,
                              turn     -> 1 turn | 2-5 turns | 6+ turns
2. silver.llm_requests_clean  telemetry, cleaned + deduplicated on request_id,
                              joined to conversations on conversation_hash
3. silver.orphan_telemetry    valid telemetry whose conversation has not arrived
                              yet; retried every run (late-arriving dimension)
"""
from __future__ import annotations

import logging

from pipeline import config
from pipeline.state import RunContext, get_watermark, set_watermark

log = logging.getLogger(__name__)

LANGUAGE_GROUP_SQL = """
    CASE
        WHEN lower(btrim(language)) IN ('english', 'en', 'eng')                     THEN 'English'
        WHEN lower(btrim(language)) IN ('german', 'de', 'deu', 'ger', 'deutsch')    THEN 'German'
        ELSE 'Other'
    END"""

TURN_BUCKET_SQL = """
    CASE
        WHEN turn IS NULL OR turn <= 1 THEN '1 turn'
        WHEN turn <= 5                 THEN '2-5 turns'
        ELSE                                '6+ turns'
    END"""


def _max_id(cur, table: str) -> int:
    cur.execute(f"SELECT coalesce(max(_bronze_id), 0) FROM {table}")
    return int(cur.fetchone()[0])


# ------------------------------------------------------------ conversations
def merge_conversations(wh, run: RunContext) -> int:
    total = 0
    with wh.cursor() as cur:
        top = _max_id(cur, "bronze.wildchat_raw")
    while True:
        with wh.cursor() as cur:
            lo = get_watermark(cur, "bronze_wildchat_id")
            if lo >= top:
                break
            hi = min(top, lo + config.SILVER_CHUNK_ROWS)
            cur.execute(
                f"""
                INSERT INTO silver.conversations AS tgt
                    (conversation_hash, conv_timestamp, turn, language, language_group,
                     turn_depth_bucket, country, _updated_at)
                SELECT DISTINCT ON (conversation_hash)
                       conversation_hash, "timestamp", turn, btrim(language),
                       {LANGUAGE_GROUP_SQL}, {TURN_BUCKET_SQL}, btrim(country), now()
                FROM bronze.wildchat_raw
                WHERE _bronze_id > %(lo)s AND _bronze_id <= %(hi)s
                  AND conversation_hash IS NOT NULL
                ORDER BY conversation_hash, "timestamp" DESC NULLS LAST, _bronze_id DESC
                ON CONFLICT (conversation_hash) DO UPDATE SET
                    conv_timestamp    = EXCLUDED.conv_timestamp,
                    turn              = EXCLUDED.turn,
                    language          = EXCLUDED.language,
                    language_group    = EXCLUDED.language_group,
                    turn_depth_bucket = EXCLUDED.turn_depth_bucket,
                    country           = EXCLUDED.country,
                    _updated_at       = now()
                WHERE tgt.conv_timestamp IS NULL
                   OR EXCLUDED.conv_timestamp >= tgt.conv_timestamp
                """,
                {"lo": lo, "hi": hi},
            )
            total += cur.rowcount
            set_watermark(cur, "bronze_wildchat_id", hi)
        wh.commit()
    if total:
        run.log(f"silver.conversations upserted {total:,}")
    run.conversations_upserted += total
    return total


# ----------------------------------------------------------------- requests
_BATCH_SQL = """
CREATE TEMP TABLE tmp_batch ON COMMIT DROP AS
WITH raw AS (
    SELECT b._bronze_id,
           CASE WHEN btrim(b.request_id) ~* '^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$'
                THEN lower(btrim(b.request_id)) END                          AS request_id,
           NULLIF(btrim(b.conversation_hash), '')                            AS conversation_hash,
           lower(btrim(b.routed_provider))                                   AS p,
           CASE WHEN b.input_tokens  >= 0 THEN b.input_tokens  END           AS input_tokens,
           CASE WHEN b.output_tokens >= 0 THEN b.output_tokens END           AS output_tokens,
           CASE WHEN b.latency_ms    >  0 THEN b.latency_ms    END           AS latency_ms,
           CASE WHEN b.cost_usd      >= 0 THEN b.cost_usd      END           AS cost_usd,
           b.created_at,
           (b.request_id IS NULL OR b.conversation_hash IS NULL OR b.routed_provider IS NULL
            OR b.input_tokens IS NULL OR b.output_tokens IS NULL OR b.latency_ms IS NULL
            OR b.cost_usd IS NULL OR b.created_at IS NULL)                   AS has_null
    FROM bronze.telemetry_raw b
    WHERE b._bronze_id > %(lo)s AND b._bronze_id <= %(hi)s
), std AS (
    SELECT r.*,
           CASE
               WHEN p LIKE 'claude%%' OR p LIKE 'anthropic%%'                  THEN 'Claude'
               WHEN p LIKE 'gemini%%' OR p LIKE 'google%%'                     THEN 'Gemini'
               WHEN p LIKE 'gpt%%' OR p LIKE 'openai%%' OR p LIKE 'chatgpt%%'  THEN 'GPT'
           END AS routed_provider
    FROM raw r
)
SELECT s._bronze_id, s.request_id, s.conversation_hash, s.routed_provider,
       s.input_tokens, s.output_tokens, s.latency_ms, s.created_at, s.has_null,
       -- cost: keep the source value; if missing, impute from the price table
       coalesce(s.cost_usd,
                round(s.input_tokens  * pr.usd_per_1m_input  / 1e6
                    + s.output_tokens * pr.usd_per_1m_output / 1e6, 6))    AS cost_usd,
       (s.cost_usd IS NULL)                                                 AS cost_imputed,
       (s.request_id IS NOT NULL AND s.conversation_hash IS NOT NULL
        AND s.routed_provider IS NOT NULL AND s.input_tokens IS NOT NULL
        AND s.output_tokens IS NOT NULL AND s.created_at IS NOT NULL)       AS is_valid
FROM std s
LEFT JOIN meta.provider_pricing pr ON pr.routed_provider = s.routed_provider
"""

_INSERT_CLEAN_SQL = """
WITH ins AS (
    INSERT INTO silver.llm_requests_clean
        (request_id, conversation_hash, routed_provider, input_tokens, output_tokens, total_tokens,
         latency_ms, cost_usd, cost_was_imputed, created_at, request_date,
         language, language_group, turn, turn_depth_bucket, country, _bronze_id)
    SELECT DISTINCT ON (t.request_id)
           t.request_id::uuid, t.conversation_hash, t.routed_provider, t.input_tokens, t.output_tokens,
           t.input_tokens + t.output_tokens, t.latency_ms, t.cost_usd, t.cost_imputed, t.created_at,
           (t.created_at AT TIME ZONE 'UTC')::date,
           c.language, c.language_group, c.turn, c.turn_depth_bucket, c.country, t._bronze_id
    FROM tmp_batch t
    JOIN silver.conversations c ON c.conversation_hash = t.conversation_hash
    WHERE t.is_valid
    ORDER BY t.request_id, t._bronze_id
    ON CONFLICT (request_id) DO NOTHING
    RETURNING latency_ms
)
SELECT count(*), count(latency_ms), coalesce(sum(latency_ms), 0) FROM ins
"""

_INSERT_ORPHANS_SQL = """
WITH ins AS (
    INSERT INTO silver.orphan_telemetry
        (request_id, conversation_hash, routed_provider, input_tokens, output_tokens,
         latency_ms, cost_usd, created_at, _bronze_id)
    SELECT DISTINCT ON (t.request_id)
           t.request_id, t.conversation_hash, t.routed_provider, t.input_tokens, t.output_tokens,
           t.latency_ms, t.cost_usd, t.created_at, t._bronze_id
    FROM tmp_batch t
    WHERE t.is_valid
      AND NOT EXISTS (SELECT 1 FROM silver.conversations c WHERE c.conversation_hash = t.conversation_hash)
      AND NOT EXISTS (SELECT 1 FROM silver.llm_requests_clean s WHERE s.request_id = t.request_id::uuid)
    ORDER BY t.request_id, t._bronze_id
    ON CONFLICT (request_id) DO NOTHING
    RETURNING 1
)
SELECT count(*) FROM ins
"""


def baseline_latency(wh) -> float | None:
    with wh.cursor() as cur:
        cur.execute("SELECT avg(latency_ms) FROM silver.llm_requests_clean")
        v = cur.fetchone()[0]
    return float(v) if v is not None else None


def merge_requests(wh, run: RunContext) -> int:
    run.baseline_mean_latency_ms = baseline_latency(wh)
    total = 0
    with wh.cursor() as cur:
        top = _max_id(cur, "bronze.telemetry_raw")
    while True:
        with wh.cursor() as cur:
            lo = get_watermark(cur, "bronze_telemetry_id")
            if lo >= top:
                break
            hi = min(top, lo + config.SILVER_CHUNK_ROWS)
            cur.execute(_BATCH_SQL, {"lo": lo, "hi": hi})
            cur.execute("""SELECT count(*), count(*) FILTER (WHERE has_null),
                                  count(*) FILTER (WHERE NOT is_valid) FROM tmp_batch""")
            n_batch, n_null, n_invalid = cur.fetchone()
            cur.execute(_INSERT_CLEAN_SQL)
            n_ins, n_lat, lat_sum = cur.fetchone()
            cur.execute(_INSERT_ORPHANS_SQL)
            n_orphan = cur.fetchone()[0]
            set_watermark(cur, "bronze_telemetry_id", hi)
        wh.commit()

        n_valid = n_batch - n_invalid
        run.batch_rows_evaluated += n_batch
        run.null_rows += n_null
        run.invalid_rows += n_invalid
        run.silver_rows_inserted += n_ins
        run.orphan_rows += n_orphan
        run.duplicate_rows += max(0, n_valid - n_ins - n_orphan)
        run.latency_n += n_lat
        run.latency_sum += float(lat_sum)
        total += n_ins
        log.info("silver.requests chunk (%s, %s]: batch=%s inserted=%s orphans=%s invalid=%s",
                 lo, hi, f"{n_batch:,}", f"{n_ins:,}", n_orphan, n_invalid)
    if run.batch_rows_evaluated:
        run.log(f"silver.llm_requests_clean +{run.silver_rows_inserted:,} "
                f"(evaluated {run.batch_rows_evaluated:,}, dup {run.duplicate_rows:,}, "
                f"invalid {run.invalid_rows:,}, orphan {run.orphan_rows:,})")
    return total


def resolve_orphans(wh, run: RunContext) -> int:
    """Join orphans whose conversation has now arrived; move them into silver."""
    with wh.cursor() as cur:
        cur.execute(
            """
            WITH moved AS (
                DELETE FROM silver.orphan_telemetry o
                USING silver.conversations c
                WHERE o.conversation_hash = c.conversation_hash
                RETURNING o.*
            ), ins AS (
                INSERT INTO silver.llm_requests_clean
                    (request_id, conversation_hash, routed_provider, input_tokens, output_tokens,
                     total_tokens, latency_ms, cost_usd, created_at, request_date,
                     language, language_group, turn, turn_depth_bucket, country, _bronze_id)
                SELECT m.request_id::uuid, m.conversation_hash, m.routed_provider, m.input_tokens,
                       m.output_tokens, m.input_tokens + m.output_tokens, m.latency_ms, m.cost_usd,
                       m.created_at, (m.created_at AT TIME ZONE 'UTC')::date,
                       c.language, c.language_group, c.turn, c.turn_depth_bucket, c.country, m._bronze_id
                FROM moved m JOIN silver.conversations c USING (conversation_hash)
                ON CONFLICT (request_id) DO NOTHING
                RETURNING 1
            )
            SELECT count(*) FROM ins
            """
        )
        n = cur.fetchone()[0]
    wh.commit()
    if n:
        run.log(f"silver: resolved {n:,} late-arriving orphan rows")
    run.orphans_resolved += n
    return n
