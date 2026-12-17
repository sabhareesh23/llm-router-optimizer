-- =============================================================================
-- WAREHOUSE — Medallion architecture (bronze -> silver -> gold) + meta
-- =============================================================================
CREATE SCHEMA IF NOT EXISTS bronze;
CREATE SCHEMA IF NOT EXISTS silver;
CREATE SCHEMA IF NOT EXISTS gold;
CREATE SCHEMA IF NOT EXISTS meta;

-- ----------------------------------------------------------------- META -----
-- High-water marks for every incremental step (exactly-once processing).
CREATE TABLE IF NOT EXISTS meta.watermarks (
    name        TEXT PRIMARY KEY,
    value       BIGINT      NOT NULL DEFAULT 0,
    updated_at  TIMESTAMPTZ NOT NULL DEFAULT now()
);
INSERT INTO meta.watermarks (name, value) VALUES
    ('source_telemetry_src_id', 0),          -- last source src_id copied into bronze
    ('bronze_wildchat_id',      0),          -- last bronze.wildchat_raw id merged into silver
    ('bronze_telemetry_id',     0)           -- last bronze.telemetry_raw id merged into silver
ON CONFLICT (name) DO NOTHING;

-- Which MinIO objects were already ingested (+ schema-drift findings per file).
CREATE TABLE IF NOT EXISTS meta.file_manifest (
    object_key       TEXT        NOT NULL,
    etag             TEXT        NOT NULL,
    file_format      TEXT,
    rows_loaded      BIGINT,
    extra_columns    TEXT[],                 -- columns we did not expect (schema drift)
    missing_columns  TEXT[],                 -- expected columns that were absent
    status           TEXT        NOT NULL,   -- LOADED | FAILED
    error            TEXT,
    loaded_at        TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (object_key, etag)
);

-- Illustrative token prices (USD per 1M tokens); kept in sync by the pipeline.
CREATE TABLE IF NOT EXISTS meta.provider_pricing (
    routed_provider     TEXT PRIMARY KEY,
    usd_per_1m_input    NUMERIC(10,4) NOT NULL,
    usd_per_1m_output   NUMERIC(10,4) NOT NULL
);

-- --------------------------------------------------------------- BRONZE -----
-- Append-only, raw-as-delivered copies. Nothing is ever updated or deleted.
CREATE TABLE IF NOT EXISTS bronze.wildchat_raw (
    _bronze_id         BIGSERIAL PRIMARY KEY,
    conversation_hash  TEXT,
    "timestamp"        TIMESTAMPTZ,
    turn               INTEGER,
    language           TEXT,
    country            TEXT,
    _extra_columns     JSONB,                -- unexpected columns are preserved here
    _source_file       TEXT        NOT NULL,
    _ingested_at       TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS bronze.telemetry_raw (
    _bronze_id         BIGSERIAL PRIMARY KEY,
    src_id             BIGINT,
    request_id         TEXT,
    conversation_hash  TEXT,
    routed_provider    TEXT,
    input_tokens       INTEGER,
    output_tokens      INTEGER,
    latency_ms         NUMERIC(10,2),
    cost_usd           NUMERIC(12,6),
    created_at         TIMESTAMPTZ,
    _ingested_at       TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- --------------------------------------------------------------- SILVER -----
-- Conversation dimension: one row per conversation_hash (latest wins).
CREATE TABLE IF NOT EXISTS silver.conversations (
    conversation_hash  TEXT PRIMARY KEY,
    conv_timestamp     TIMESTAMPTZ,
    turn               INTEGER,
    language           TEXT,
    language_group     TEXT NOT NULL,        -- English | German | Other
    turn_depth_bucket  TEXT NOT NULL,        -- 1 turn | 2-5 turns | 6+ turns
    country            TEXT,
    _updated_at        TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS ix_conversations_lang ON silver.conversations (language_group);

-- The cleaned, deduplicated, joined fact table.
CREATE TABLE IF NOT EXISTS silver.llm_requests_clean (
    request_id         UUID PRIMARY KEY,     -- dedup key
    conversation_hash  TEXT        NOT NULL,
    routed_provider    TEXT        NOT NULL, -- standardised: Claude | Gemini | GPT
    input_tokens       INTEGER     NOT NULL,
    output_tokens      INTEGER     NOT NULL,
    total_tokens       INTEGER     NOT NULL,
    latency_ms         NUMERIC(10,2),        -- may be NULL (excluded from AVG)
    cost_usd           NUMERIC(12,6) NOT NULL,
    cost_was_imputed   BOOLEAN     NOT NULL DEFAULT FALSE,
    created_at         TIMESTAMPTZ NOT NULL,
    request_date       DATE        NOT NULL,
    language           TEXT,
    language_group     TEXT        NOT NULL,
    turn               INTEGER,
    turn_depth_bucket  TEXT        NOT NULL,
    country            TEXT,
    _bronze_id         BIGINT,
    _processed_at      TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS ix_llm_clean_date ON silver.llm_requests_clean (request_date);

-- Telemetry whose conversation_hash has not (yet) arrived from MinIO.
-- Retried every run so late-arriving conversations still get joined.
CREATE TABLE IF NOT EXISTS silver.orphan_telemetry (
    request_id         TEXT PRIMARY KEY,
    conversation_hash  TEXT,
    routed_provider    TEXT,
    input_tokens       INTEGER,
    output_tokens      INTEGER,
    latency_ms         NUMERIC(10,2),
    cost_usd           NUMERIC(12,6),
    created_at         TIMESTAMPTZ,
    _bronze_id         BIGINT,
    first_seen_at      TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- ----------------------------------------------------------------- GOLD -----
-- Objective 1: which provider is fastest for which conversation depth?
CREATE TABLE IF NOT EXISTS gold.obj1_avg_latency (
    routed_provider    TEXT    NOT NULL,
    turn_depth_bucket  TEXT    NOT NULL,
    avg_latency_ms     NUMERIC(10,2),
    request_count      BIGINT  NOT NULL,
    refreshed_at       TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (routed_provider, turn_depth_bucket)
);

-- Objective 2: where does the money go, per day and language group?
CREATE TABLE IF NOT EXISTS gold.obj2_daily_spend (
    date               DATE    NOT NULL,
    language_group     TEXT    NOT NULL,
    total_cost_usd     NUMERIC(14,4) NOT NULL,
    request_count      BIGINT  NOT NULL,
    total_tokens       BIGINT  NOT NULL,
    refreshed_at       TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (date, language_group)
);

-- One row per orchestrator run: data quality, drift and status log.
CREATE TABLE IF NOT EXISTS gold.observability_metrics (
    run_id                  UUID PRIMARY KEY,
    run_started_at          TIMESTAMPTZ NOT NULL,
    run_finished_at         TIMESTAMPTZ,
    duration_s              NUMERIC(10,2),
    status                  TEXT NOT NULL,     -- SUCCESS | NO_NEW_DATA | DEGRADED | FAILED
    source_db_status        TEXT,              -- UP | DOWN
    wildchat_rows_ingested  BIGINT DEFAULT 0,
    telemetry_rows_ingested BIGINT DEFAULT 0,
    silver_rows_inserted    BIGINT DEFAULT 0,
    batch_rows_evaluated    BIGINT DEFAULT 0,
    duplicate_rows          BIGINT DEFAULT 0,
    duplicate_pct           NUMERIC(6,2),
    null_rows               BIGINT DEFAULT 0,
    null_pct                NUMERIC(6,2),
    invalid_rows            BIGINT DEFAULT 0,
    orphan_rows             BIGINT DEFAULT 0,
    schema_drift_files      INTEGER DEFAULT 0,
    batch_mean_latency_ms   NUMERIC(10,2),
    baseline_mean_latency_ms NUMERIC(10,2),
    latency_drift_pct       NUMERIC(8,2),
    duplicate_alert         BOOLEAN DEFAULT FALSE,
    latency_drift_alert     BOOLEAN DEFAULT FALSE,
    gold_refreshed          BOOLEAN DEFAULT FALSE,
    bronze_wildchat_count   BIGINT,
    bronze_telemetry_count  BIGINT,
    silver_conversations_count BIGINT,
    silver_requests_count   BIGINT,
    orphan_backlog_count    BIGINT,
    gold_obj1_rows          BIGINT,
    gold_obj2_rows          BIGINT,
    message                 TEXT,
    events                  JSONB              -- ordered list of stage log lines
);
CREATE INDEX IF NOT EXISTS ix_obs_started ON gold.observability_metrics (run_started_at DESC);
