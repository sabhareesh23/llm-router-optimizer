"""Synthetic router-telemetry model, shared by the generator and the demo spike.

It is a toy, but a coherent one:
  * deeper conversations carry more context  -> more input tokens
  * latency = provider overhead + per-output-token speed + prefill cost + noise
  * cost    = tokens x illustrative per-1M-token prices (pipeline/config.py)
  * the "router" prefers different providers per conversation depth
"""
from __future__ import annotations

import io
import uuid

import numpy as np
import pandas as pd

from pipeline import config

# provider -> (overhead ms, ms per output token, ms per 1k input tokens)
LATENCY_PROFILE = {
    "Claude": (550.0, 13.0, 45.0),
    "GPT": (420.0, 11.0, 40.0),
    "Gemini": (330.0, 8.5, 30.0),
}
# routing policy by turn depth: P(Claude), P(GPT), P(Gemini)
ROUTING = {
    "1 turn": [0.25, 0.45, 0.30],
    "2-5 turns": [0.33, 0.40, 0.27],
    "6+ turns": [0.45, 0.30, 0.25],
}
PROVIDER_ORDER = ["Claude", "GPT", "Gemini"]
MESSY_VARIANTS = {"Claude": [" claude", "CLAUDE", "anthropic-claude"],
                  "GPT": ["gpt", " GPT-4o ", "openai"],
                  "Gemini": ["gemini ", "GEMINI", "google-gemini"]}


def turn_bucket(turn: np.ndarray) -> np.ndarray:
    t = np.nan_to_num(turn.astype(float), nan=1.0)
    return np.where(t <= 1, "1 turn", np.where(t <= 5, "2-5 turns", "6+ turns"))


def choose_providers(rng, buckets: np.ndarray) -> np.ndarray:
    out = np.empty(len(buckets), dtype=object)
    for b, probs in ROUTING.items():
        m = buckets == b
        out[m] = rng.choice(PROVIDER_ORDER, m.sum(), p=probs)
    return out


def tokens(rng, turn: np.ndarray, n: int, *, heavy: bool = False):
    t = np.nan_to_num(turn.astype(float), nan=1.0).clip(1, 100)
    if heavy:   # demo spike: long German documents, long answers
        inp = rng.integers(8_000, 30_000, n)
        out = rng.integers(2_000, 6_000, n)
    else:
        inp = rng.lognormal(np.log(320), 0.8, n) + (t - 1) * rng.normal(260, 60, n).clip(50)
        out = rng.lognormal(np.log(380), 0.7, n)
    return inp.clip(5, 200_000).astype(np.int64), out.clip(1, 16_000).astype(np.int64)


def latency_ms(rng, providers: np.ndarray, inp: np.ndarray, out: np.ndarray) -> np.ndarray:
    lat = np.zeros(len(providers))
    for p, (overhead, per_out, per_1k_in) in LATENCY_PROFILE.items():
        m = providers == p
        lat[m] = overhead + out[m] * per_out + inp[m] / 1000 * per_1k_in
    lat *= rng.lognormal(0, 0.18, len(lat))  # network / load noise
    return lat.round(2)


def costs(providers: np.ndarray, inp: np.ndarray, out: np.ndarray) -> np.ndarray:
    c = np.zeros(len(providers))
    for p in config.PROVIDERS:
        m = providers == p
        c[m] = config.token_cost(p, inp[m], out[m])
    return c.round(6)


def uuids(rng, n: int) -> list[str]:
    raw = rng.bytes(16 * n)
    return [str(uuid.UUID(bytes=raw[i * 16:(i + 1) * 16], version=4)) for i in range(n)]


def build_requests(rng, conv: pd.DataFrame, created_at: pd.Series, *, heavy: bool = False) -> pd.DataFrame:
    """conv must have columns conversation_hash, turn (one row per request)."""
    n = len(conv)
    turn = conv["turn"].to_numpy(dtype=float, na_value=np.nan)
    providers = choose_providers(rng, turn_bucket(turn))
    inp, out = tokens(rng, turn, n, heavy=heavy)
    return pd.DataFrame({
        "request_id": uuids(rng, n),
        "conversation_hash": conv["conversation_hash"].to_numpy(),
        "routed_provider": providers,
        "input_tokens": inp,
        "output_tokens": out,
        "latency_ms": latency_ms(rng, providers, inp, out),
        "cost_usd": costs(providers, inp, out),
        "created_at": created_at.to_numpy(),
    })


def copy_to_source(conn, df: pd.DataFrame, chunk: int = 100_000) -> int:
    cols = ["request_id", "conversation_hash", "routed_provider", "input_tokens",
            "output_tokens", "latency_ms", "cost_usd", "created_at"]
    total = 0
    with conn.cursor() as cur:
        for start in range(0, len(df), chunk):
            part = df.iloc[start:start + chunk][cols]
            buf = io.StringIO()
            part.to_csv(buf, index=False, header=False, date_format="%Y-%m-%d %H:%M:%S.%f%z")
            buf.seek(0)
            cur.copy_expert(f"COPY public.source_telemetry ({', '.join(cols)}) FROM STDIN WITH (FORMAT csv)", buf)
            total += len(part)
    conn.commit()
    return total
