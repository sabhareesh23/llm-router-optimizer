"""Small helpers for watermarks and run-level bookkeeping."""
from __future__ import annotations

import time
import uuid
from dataclasses import dataclass, field
from datetime import datetime, timezone

from pipeline import config


def get_watermark(cur, name: str) -> int:
    cur.execute("SELECT value FROM meta.watermarks WHERE name = %s", (name,))
    row = cur.fetchone()
    return int(row[0]) if row else 0


def set_watermark(cur, name: str, value: int) -> None:
    cur.execute(
        """INSERT INTO meta.watermarks (name, value, updated_at) VALUES (%s, %s, now())
           ON CONFLICT (name) DO UPDATE SET value = EXCLUDED.value, updated_at = now()""",
        (name, int(value)),
    )


def sync_pricing(conn) -> None:
    """Keep meta.provider_pricing identical to config.PRICING (used for cost imputation)."""
    with conn.cursor() as cur:
        for provider, p in config.PRICING.items():
            cur.execute(
                """INSERT INTO meta.provider_pricing VALUES (%s, %s, %s)
                   ON CONFLICT (routed_provider) DO UPDATE
                   SET usd_per_1m_input = EXCLUDED.usd_per_1m_input,
                       usd_per_1m_output = EXCLUDED.usd_per_1m_output""",
                (provider, p["input"], p["output"]),
            )
    conn.commit()


@dataclass
class RunContext:
    """Everything one orchestrator run learns about itself (-> gold.observability_metrics)."""
    run_id: str = field(default_factory=lambda: str(uuid.uuid4()))
    started_at: datetime = field(default_factory=lambda: datetime.now(timezone.utc))
    t0: float = field(default_factory=time.monotonic)
    events: list = field(default_factory=list)
    degraded_reasons: list = field(default_factory=list)
    failed: bool = False
    source_db_status: str = "UP"

    wildchat_rows_ingested: int = 0
    telemetry_rows_ingested: int = 0
    silver_rows_inserted: int = 0
    conversations_upserted: int = 0
    batch_rows_evaluated: int = 0
    duplicate_rows: int = 0
    null_rows: int = 0
    invalid_rows: int = 0
    orphan_rows: int = 0
    orphans_resolved: int = 0
    schema_drift_files: int = 0
    latency_sum: float = 0.0
    latency_n: int = 0
    baseline_mean_latency_ms: float | None = None
    gold_refreshed: bool = False

    def log(self, msg: str) -> None:
        stamp = datetime.now(timezone.utc).strftime("%H:%M:%S")
        self.events.append(f"{stamp} {msg}")

    @property
    def batch_mean_latency_ms(self) -> float | None:
        return self.latency_sum / self.latency_n if self.latency_n else None

    @property
    def status(self) -> str:
        if self.failed:
            return "FAILED"
        if self.degraded_reasons:
            return "DEGRADED"
        if (self.wildchat_rows_ingested + self.telemetry_rows_ingested
                + self.silver_rows_inserted + self.orphans_resolved) == 0:
            return "NO_NEW_DATA"
        return "SUCCESS"
