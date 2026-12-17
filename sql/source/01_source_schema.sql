-- =============================================================================
-- SOURCE 2 — operational database of the LLM router (synthetic telemetry)
-- =============================================================================
-- src_id is a technical, monotonically increasing key used ONLY for
-- incremental extraction (CDC-style high-water mark). request_id is the
-- business key and is deliberately NOT unique here: the generator injects
-- a small share of duplicate deliveries, like a real at-least-once logger.

CREATE TABLE IF NOT EXISTS public.source_telemetry (
    src_id            BIGSERIAL PRIMARY KEY,
    request_id        UUID        NOT NULL,
    conversation_hash TEXT        NOT NULL,
    routed_provider   TEXT,                 -- 'Claude' | 'Gemini' | 'GPT' (+ messy variants)
    input_tokens      INTEGER,
    output_tokens     INTEGER,
    latency_ms        NUMERIC(10,2),
    cost_usd          NUMERIC(12,6),
    created_at        TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS ix_source_telemetry_hash    ON public.source_telemetry (conversation_hash);
CREATE INDEX IF NOT EXISTS ix_source_telemetry_created ON public.source_telemetry (created_at);
