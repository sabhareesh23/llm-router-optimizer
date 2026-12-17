"""Central configuration — every value can be overridden with an env variable.

Defaults point at the host-mapped ports from docker-compose.yml, so every
script also runs straight from your laptop (outside Docker).
"""
from __future__ import annotations

import os


def _env(name: str, default: str) -> str:
    return os.getenv(name, default)


# ---------------------------------------------------------------- MinIO / S3
S3_ENDPOINT = _env("S3_ENDPOINT", "http://localhost:9000")
S3_ACCESS_KEY = _env("S3_ACCESS_KEY", "minioadmin")
S3_SECRET_KEY = _env("S3_SECRET_KEY", "minioadmin")
S3_BUCKET = _env("S3_BUCKET", "wildchat-raw")
S3_PREFIX = _env("S3_PREFIX", "wildchat/")

# ---------------------------------------------------------- PostgreSQL DSNs
SOURCE_PG = dict(
    host=_env("SOURCE_PG_HOST", "localhost"),
    port=int(_env("SOURCE_PG_PORT", "5433")),
    dbname=_env("SOURCE_PG_DB", "router_source"),
    user=_env("SOURCE_PG_USER", "router"),
    password=_env("SOURCE_PG_PASSWORD", "router"),
)
WAREHOUSE_PG = dict(
    host=_env("WAREHOUSE_PG_HOST", "localhost"),
    port=int(_env("WAREHOUSE_PG_PORT", "5434")),
    dbname=_env("WAREHOUSE_PG_DB", "warehouse"),
    user=_env("WAREHOUSE_PG_USER", "dwh"),
    password=_env("WAREHOUSE_PG_PASSWORD", "dwh"),
)

# ------------------------------------------------------------ Orchestration
POLL_INTERVAL_SECONDS = int(_env("POLL_INTERVAL_SECONDS", "60"))
SOURCE_RETRY_ATTEMPTS = int(_env("SOURCE_RETRY_ATTEMPTS", "3"))
SOURCE_RETRY_BASE_SECONDS = float(_env("SOURCE_RETRY_BASE_SECONDS", "2"))
SOURCE_CONNECT_TIMEOUT = int(_env("SOURCE_CONNECT_TIMEOUT", "5"))
TELEMETRY_CHUNK_ROWS = int(_env("TELEMETRY_CHUNK_ROWS", "200000"))
SILVER_CHUNK_ROWS = int(_env("SILVER_CHUNK_ROWS", "250000"))

# --------------------------------------------------------- Alert thresholds
DUPLICATE_ALERT_PCT = float(_env("DUPLICATE_ALERT_PCT", "5"))
LATENCY_DRIFT_ALERT_PCT = float(_env("LATENCY_DRIFT_ALERT_PCT", "20"))
DASHBOARD_REFRESH_SECONDS = int(_env("DASHBOARD_REFRESH_SECONDS", "10"))

# ---------------------------------------------------------- Source 1 schema
# The contract we expect from the WildChat metadata files in MinIO.
WILDCHAT_COLUMNS = ["conversation_hash", "timestamp", "turn", "language", "country"]

# ------------------------------------------------------------ Token pricing
# ILLUSTRATIVE USD prices per 1M tokens, used for the synthetic cost_usd.
# They are NOT official list prices — edit them to match your own contracts.
PRICING = {
    "Claude": {"input": 3.00, "output": 15.00},
    "GPT": {"input": 2.50, "output": 10.00},
    "Gemini": {"input": 1.25, "output": 5.00},
}
PROVIDERS = list(PRICING)


def token_cost(provider: str, input_tokens, output_tokens):
    """cost = in * price_in / 1M + out * price_out / 1M (works on numpy arrays too)."""
    p = PRICING[provider]
    return input_tokens * p["input"] / 1e6 + output_tokens * p["output"] / 1e6
