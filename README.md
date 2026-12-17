# 🧭 Multi-Model LLM Router & Token Cost Optimizer

A **local-first data engineering project** that runs entirely in Docker. It joins **1M real LLM conversations** (WildChat metadata in MinIO S3) with **1M+ synthetic routing-telemetry rows** (PostgreSQL), pushes them through a **Bronze → Silver → Gold** medallion warehouse, and shows the results on a **live Streamlit dashboard**. The dashboard answers two questions:

1. 🎯 **Which provider (Claude / Gemini / GPT) is fastest for short vs. deep conversations?**
2. 💶 **How much do we spend per day, per language group (English / German / Other)?**

…and it keeps an eye on itself with **observability**: duplicates, nulls, latency drift, schema drift and source outages.

---

## 📑 Contents
1. [Architecture](#-architecture)
2. [Directory tree](#-directory-tree)
3. [Quick start](#-quick-start-about-10-minutes)
4. [Live demo script](#-live-demo-script)
5. [Data sources](#-data-sources)
6. [Medallion layers](#-medallion-layers)
7. [Orchestration](#-orchestration)
8. [Robustness & observability](#-robustness--observability)
9. [Dashboard](#-dashboard)
10. [Configuration](#-configuration)
11. [Performance (measured)](#-performance-measured)
12. [Troubleshooting](#-troubleshooting)
13. [Citations](#-citations)

---

## 🏗 Architecture

```mermaid
flowchart LR
    HF["🤗 Hugging Face<br/>allenai/WildChat-1M<br/>(+ WildChat-4.8M top-up)"]
    GEN["🐍 generate_telemetry.py<br/>synthetic router logs"]
    SPIKE["💥 demo_inject_spike.py<br/>5,000 German requests"]

    subgraph S1["Source 1 · MinIO S3"]
        MINIO[("wildchat-raw/<br/>part-*.parquet<br/>1,000,000 rows")]
    end
    subgraph S2["Source 2 · PostgreSQL :5433"]
        SRC[("source_telemetry<br/>1,050,000 rows")]
    end

    subgraph WH["Warehouse · PostgreSQL :5434"]
        direction LR
        subgraph B["🥉 Bronze (append-only)"]
            BW[bronze.wildchat_raw]
            BT[bronze.telemetry_raw]
        end
        subgraph SV["🥈 Silver (clean + dedup + join)"]
            SC[silver.conversations]
            SR[silver.llm_requests_clean]
            SO[silver.orphan_telemetry]
        end
        subgraph G["🥇 Gold"]
            G1[gold.obj1_avg_latency]
            G2[gold.obj2_daily_spend]
            GO[gold.observability_metrics]
        end
        META[(meta.watermarks<br/>meta.file_manifest)]
    end

    ORCH{{"⏱ orchestrator.py<br/>every 60 s"}}
    APP["📊 app.py · Streamlit :8501<br/>auto-refresh 10 s"]

    HF -->|"5 columns only<br/>(no text arrays)"| MINIO
    GEN --> SRC
    SPIKE --> SRC
    MINIO --> BW
    SRC -->|"src_id > watermark<br/>retry 3x, backoff"| BT
    BW --> SC
    BT --> SR
    SC --> SR
    BT -.->|"no conversation yet"| SO
    SO -.->|"retried each run"| SR
    SR --> G1 & G2
    ORCH -. drives .-> B & SV & G
    ORCH -. logs .-> GO
    G1 & G2 & GO --> APP

```

Plain-text version (if Mermaid does not render for you):

```
 Hugging Face ──(5 cols)──► MinIO S3 (1M rows Parquet) ─┐
                                                         │      ┌───────── Warehouse PostgreSQL ─────────┐
 generate_telemetry.py ──► Source PG (1.05M rows) ───────┼─────►│ 🥉 bronze  → 🥈 silver → 🥇 gold        │──► Streamlit :8501
 demo_inject_spike.py  ──►        (live inserts)         │      │   (raw)      (clean)     (aggregates)  │
                                                         │      └────────────────────────────────────────┘
                                 orchestrator.py ────────┘  polls every 60 s, logs every run to gold.observability_metrics
```

🧠 **Analogy:** think of a restaurant kitchen 🍳. **Bronze** is the delivery room: every box gets stacked exactly as it arrived, nothing is thrown away. **Silver** is the prep station: wash, cut, remove the rotten bits (bad rows), throw out double deliveries (duplicates). **Gold** is the plated dish the guest (the dashboard) actually sees. The **orchestrator** is the head chef who checks for new deliveries every minute, and the **observability table** is the kitchen logbook.

---

## 🌳 Directory tree

```
llm-router-optimizer/
├── docker-compose.yml          # MinIO, 2× PostgreSQL, orchestrator, dashboard, setup job
├── Dockerfile                  # one Python image for setup, orchestrator and dashboard
├── requirements.txt
├── .env.example                # every knob, copy to .env
├── README.md
├── orchestrator.py             # ⏱ 60-second polling loop (or --once)
├── app.py                      # 📊 Streamlit dashboard (2 tabs)
├── demo.sh                     # 🎬 one-word demo commands (reset, spike, drift, powercut …)
├── PROMPTS.md                  # 🤖 AI tool usage + prompts (course requirement)
├── sql/
│   ├── source/01_source_schema.sql        # source_telemetry
│   └── warehouse/01_medallion_schema.sql  # bronze / silver / gold / meta
├── pipeline/
│   ├── config.py               # env-driven settings + illustrative token prices
│   ├── connections.py          # PG retry/backoff, MinIO client
│   ├── state.py                # watermarks + RunContext (per-run metrics)
│   ├── bronze.py               # MinIO → bronze (schema-drift safe), source → bronze
│   ├── silver.py               # standardise, dedup, join, orphan handling
│   ├── gold.py                 # aggregates + observability record
│   └── synth.py                # telemetry model shared by generator & spike
└── scripts/
    ├── load_wildchat_to_minio.py   # Source 1: 1M real rows → MinIO Parquet
    ├── generate_telemetry.py       # Source 2: 1.05M synthetic rows → PostgreSQL
    ├── demo_inject_spike.py        # 💥 5,000 high-token German requests
    └── demo_schema_drift.py        # 🧬 files with extra / missing columns (+ corrupt file)
```

---

## 🚀 Quick start (about 10 minutes)

**You need:** Docker Desktop (or Docker Engine + Compose v2), about 4 GB free RAM and 2 GB disk, and internet access to `huggingface.co` for the one-time download.

```bash
# 0) configuration (defaults work out of the box)
cp .env.example .env

# 1) start infrastructure + orchestrator + dashboard
docker compose up -d --build

# 2) one-time data setup: 1M WildChat rows → MinIO, 1.05M telemetry rows → source PG
docker compose --profile setup run --rm setup

# 3) open the dashboard — the first orchestrator run loads everything (~1 min)
open http://localhost:8501          # Windows: start http://localhost:8501
```

Useful endpoints:

| What | Where | Login |
|---|---|---|
| 📊 Dashboard | http://localhost:8501 | – |
| 🪣 MinIO console | http://localhost:9001 | `minioadmin` / `minioadmin` |
| 🐘 Source PG | `localhost:5433` db `router_source` | `router` / `router` |
| 🏛 Warehouse PG | `localhost:5434` db `warehouse` | `dwh` / `dwh` |

```bash
docker compose logs -f orchestrator     # watch the pipeline think
```

> 💡 **Port already in use?** If another project's containers hold ports 5433 / 5434 / 8501, stop them first (for example `docker stop source-db warehouse-db dashboard`) and run `docker compose up -d` again.

> 💡 **No internet / just testing?** `docker compose --profile setup run --rm -e SETUP_ARGS=--mock setup` uses **synthetic WildChat-shaped data** instead of the real dataset. It is for CI / offline testing only and is labelled as mock everywhere.

---

## 🎬 Live demo script

Every demo is **one short command** via `demo.sh` (run `chmod +x demo.sh` once). Keep the dashboard open, and optionally a second terminal with `docker compose logs -f orchestrator`.

### 0) 🔄 Start from a calm dashboard

```bash
./demo.sh reset        # regenerate telemetry (WildChat kept), wait ~1-2 min
```

### 1) 💥 Spike → dashboard updates on its own

```bash
./demo.sh spike
```

Within **one poll cycle** you should see:
* **Business Objectives:** the *Latest day* panel shows today's 🇩🇪 German spend (≈ $400 for 5,000 long requests), and the Obj 1 bars move.
* **Pipeline Observability:** a new run with `+5,000` rows and a red **latency drift** alert (the spike's requests are about 7× slower than the baseline).

Add duplicates to also trigger the **duplicate-rate alert (> 5 %)**:

```bash
docker compose exec orchestrator python scripts/demo_inject_spike.py --dup-rate 0.1
```

⏱ **"Within 1 minute":** worst case is *poll interval (60 s) + run time (about 1 s for an incremental batch) + dashboard refresh (10 s)*; on average it is about half that. To guarantee less than 60 s worst case on stage, set `POLL_INTERVAL_SECONDS=45` in `.env` and run `docker compose up -d orchestrator`.

### 2) 🧬 Schema drift → no crash

```bash
./demo.sh drift
```

Uploads a Parquet file with **2 extra columns**, a CSV with **1 extra + 1 missing column + messy headers**, and a **corrupt** file. Verified result: both drift files are LOADED (2,000 rows each, extras preserved in `bronze.wildchat_raw._extra_columns` as JSONB), the corrupt file is marked FAILED with its error, and the run continues. Check **Pipeline Observability → Schema drift & file log**, or:

```sql
SELECT object_key, status, extra_columns, missing_columns FROM meta.file_manifest ORDER BY loaded_at DESC;
SELECT _source_file, _extra_columns FROM bronze.wildchat_raw WHERE _extra_columns IS NOT NULL LIMIT 3;
```

### 3) 🔌 Source PostgreSQL goes offline → graceful degradation

```bash
./demo.sh outage       # 3 retries (2 s, 4 s, 8 s) → run DEGRADED
```

The dashboard shows an orange **DEGRADED** banner plus "Source PostgreSQL is offline". **Both Gold charts keep showing the last good data.**

```bash
./demo.sh recover      # next run is SUCCESS / NO_NEW_DATA again
```

### 4) ⚡ Power cut → nothing is lost

```bash
./demo.sh status       # 📸 note the numbers
./demo.sh pause        # pipeline down …
./demo.sh spike        # … while 5,000 new rows arrive (they wait in the source)
./demo.sh status       # source +5,000, bronze/silver unchanged
./demo.sh powercut     # docker compose kill — every container dies instantly
./demo.sh restart      # power back on
./demo.sh status       # ~1 min later: old numbers intact, bronze/silver +5,000, watermark +5,000
```

Why it works: the data lives in **Docker volumes on disk** (see below), and the pipeline commits each batch **together with its watermark** in one transaction. A crash mid-batch rolls back the unfinished batch, and the next run resumes exactly where it stopped: no loss, no duplicates.

### 5) 💾 Show where the data is stored

* **Docker Desktop → Volumes:**
  * `llm-router-optimizer_minio-data`: the downloaded WildChat Parquet files (`wildchat-raw/wildchat/part-0000X.parquet`; MinIO stores each object as a folder with `xl.meta`)
  * `llm-router-optimizer_source-pg-data`: the source database (1.05M router logs)
  * `llm-router-optimizer_warehouse-pg-data`: Bronze, Silver, Gold
* **Terminal:**
  ```bash
  docker volume ls | grep llm-router
  docker compose exec minio ls -lh /data/wildchat-raw/wildchat/
  ```
* **VS Code PostgreSQL extension** (Connection String tab, password in its own field):
  * `postgresql://router@localhost:5433/router_source` (password `router`)
  * `postgresql://dwh@localhost:5434/warehouse` (password `dwh`) → `warehouse → Schemas → bronze / silver / gold` → right-click a table → *Select Top 1000*
  * Link files to rows: `SELECT _source_file, count(*) FROM bronze.wildchat_raw GROUP BY 1 ORDER BY 1;`

On a Mac, Docker Desktop keeps all volumes inside one disk image (`~/Library/Containers/com.docker.docker/Data/vms/0/data/Docker.raw`), so you browse them through Docker, not Finder.

### 6) 🔍 Peek inside the warehouse

```bash
docker compose exec warehouse-db psql -U dwh -d warehouse -c \
  "SELECT run_started_at, status, telemetry_rows_ingested, duplicate_pct, latency_drift_pct
   FROM gold.observability_metrics ORDER BY run_started_at DESC LIMIT 5;"
```

### ✅ Verified run (MacBook Air, real WildChat data)

After all demos, every row was accounted for:
* Bronze WildChat **1,004,000** = 1,000,000 downloaded + 4,000 drift rows
* Bronze telemetry **1,055,000** = 1,050,000 generated + 5,000 spike rows
* Silver conversations **985,947** = 981,947 unique hashes + 4,000 new ones from the drift files
* Silver requests **1,039,250** = 1,034,250 after dedup (15,750 duplicates removed) + 5,000 spike rows
* Orphan backlog **0**

---

## 📦 Data sources

### Source 1 — real WildChat metadata in MinIO (`scripts/load_wildchat_to_minio.py`)

* Reads **only** `conversation_hash, timestamp, turn, language, country`. Parquet is *columnar* (each column is stored separately), so the reader downloads just those column chunks and **never touches the multi-GB conversation text**. The result is 10 files of 100k rows each, **≈ 30–60 MB** in MinIO (well under the 150 MB budget).
* Uses Hugging Face `datasets` in **streaming** mode with `columns=[...]`, and falls back to a direct `pyarrow` + `HfFileSystem` reader if that path fails.
* **Why two datasets?** The current public `allenai/WildChat-1M` split holds **837,989** conversations, because toxic conversations were removed in a 2024 content update. To reach **1,000,000 real rows**, the script tops up from `allenai/WildChat-4.8M` (same schema, ungated), taking **only conversations newer than the last WildChat-1M timestamp** so no conversation is counted twice. Override this with `--datasets`.
* Note: `conversation_hash` is **not unique** in WildChat (identical conversations share a hash). Silver therefore keeps one row per hash, and the latest one wins.
* WildChat is licensed **ODC-BY**, so please cite it (see [Citations](#-citations)).

### Source 2 — synthetic router telemetry in PostgreSQL (`scripts/generate_telemetry.py`)

`source_telemetry(request_id, conversation_hash, routed_provider, input_tokens, output_tokens, latency_ms, cost_usd, created_at)`, plus a technical `src_id BIGSERIAL` used only for incremental extraction.

The model in `pipeline/synth.py` is a toy, but a coherent one:

| Field | How it is generated |
|---|---|
| `conversation_hash` | sampled from the **real** hashes in MinIO, so the two sources join |
| `routed_provider` | routing policy depends on depth (deep chats → more Claude) |
| `input_tokens` | lognormal + grows with `turn` (more context per extra turn) |
| `latency_ms` | provider overhead + ms/output-token + prefill cost + noise |
| `cost_usd` | tokens × **illustrative** USD per 1M tokens (`pipeline/config.py`, not official list prices) |
| `created_at` | shortly before the conversation's last-turn timestamp, then put on a **continuous timeline from the first WildChat date (Apr 2023) up to today** (`--timeline stretch`, default): order is preserved and there are no gaps. `--timeline shift` moves everything so the newest request is today; `--timeline original` keeps the real 2023–2024 dates. WildChat's own timestamps are never changed (the dataset itself ends in July 2025). |

🧪 **Deliberate data-quality problems** (so Silver has real work): 1.5 % duplicate deliveries, 0.5 % NULL latency, 0.3 % NULL cost, 1 % messy provider names (`' gpt '`, `GEMINI`, `anthropic-claude`, …). All of these are configurable via CLI flags.

---

## 🥉🥈🥇 Medallion layers

### 🥉 Bronze — raw, append-only
| Table | Notes |
|---|---|
| `bronze.wildchat_raw` | 5 contract columns + `_extra_columns JSONB` (schema drift) + `_source_file` + `_ingested_at` |
| `bronze.telemetry_raw` | every source column as delivered + `src_id` + `_ingested_at` |

Nothing in Bronze is ever updated or deleted, so you can always replay Silver from it.

### 🥈 Silver — clean, standardised, deduplicated, joined
| Step | Rule |
|---|---|
| Language | `English`/`en` → **English**, `German`/`de`/`deutsch` → **German**, everything else → **Other** |
| Turn depth | `≤1` → **1 turn**, `2–5` → **2-5 turns**, `≥6` → **6+ turns** |
| Provider | prefix match after `lower(trim())`: `claude*`/`anthropic*` → Claude, `gemini*`/`google*` → Gemini, `gpt*`/`openai*`/`chatgpt*` → GPT |
| Validation | invalid UUID, missing hash, unknown provider, negative or NULL tokens → row dropped and counted as *invalid* |
| Cost | NULL / negative cost → **imputed** from tokens × price (`cost_was_imputed = true`) |
| Latency | NULL / ≤ 0 → kept as NULL (excluded from AVG, counted in null %) |
| Dedup | `request_id` is the PRIMARY KEY: `DISTINCT ON` within a batch + `ON CONFLICT DO NOTHING` across batches |
| Join | inner join to `silver.conversations` on `conversation_hash` |
| Late data | telemetry whose conversation has not arrived yet → `silver.orphan_telemetry`, retried on every run |

### 🥇 Gold
| Table | Grain | Measure |
|---|---|---|
| `gold.obj1_avg_latency` | provider × turn bucket | `AVG(latency_ms)`, request count |
| `gold.obj2_daily_spend` | date × language group | `SUM(cost_usd)`, requests, tokens |
| `gold.observability_metrics` | one row per run | rows ingested, duplicate %, null %, invalid, orphans, schema-drift files, batch vs baseline latency & drift %, layer counts, status, source DB status, JSON event log |

Gold is rebuilt with `DELETE + INSERT` **inside one transaction**. Because PostgreSQL uses MVCC (every reader sees a consistent snapshot), the dashboard keeps seeing the *previous* Gold until the new one commits, and a failure rolls back so the old Gold is preserved. Rebuilding is cheap (aggregating about 1M rows takes about 1 s), and it only happens when Silver actually changed.

---

## ⏱ Orchestration

`orchestrator.py` runs one cycle every `POLL_INTERVAL_SECONDS` (default **60**), with *start-to-start* scheduling:

```
MinIO → bronze.wildchat_raw ──► silver.conversations ─┐
Source → bronze.telemetry_raw ─► silver.llm_requests_clean ◄┘ ──► (orphans retried) ──► gold ──► observability row
```

* **Incremental & exactly-once:** every step has a **high-water mark** in `meta.watermarks` (think of it as a bookmark 🔖: "I've read up to row X"). Data and the bookmark are committed **in the same transaction**, so a crash can never skip or double-load rows. MinIO files are tracked by `(object_key, ETag)` in `meta.file_manifest`. If a file is re-uploaded with new content it is loaded again; an unchanged file never is.
* **Chunked:** 200k rows per extract chunk and 250k per Silver chunk keep memory flat.
* **Single runner:** a PostgreSQL advisory lock stops two orchestrators from racing.
* `python orchestrator.py --once` runs a single cycle (handy for tests and CI).

---

## 🛡 Robustness & observability

| Failure | What happens | Where you see it |
|---|---|---|
| Extra column in Parquet/CSV | loaded; extras kept as JSONB, file flagged | file log, `schema_drift_files` |
| Missing / renamed-case column | headers normalised (`trim`, lower-case); missing → NULL, flagged | file log |
| Corrupt / unsupported file | file marked `FAILED` with the error; run continues; not retried until its ETag changes | file log |
| Source PG offline | 3 retries with exponential backoff (2 s, 4 s, 8 s) → run `DEGRADED`, other stages still run, **Gold preserved** | orange banner, `source_db_status = DOWN` |
| Source drops mid-extract | warehouse transaction rolled back, watermark unchanged → next run resumes cleanly | event log |
| MinIO offline | object ingest skipped, run `DEGRADED` | banner |
| Warehouse offline | run `FAILED`, loop keeps going | orchestrator logs |
| Duplicates > 5 % in a batch | 🔴 alert | duplicate card + trend chart |
| Mean latency drifts > ±20 % vs baseline | 🔴 alert | drift card + trend chart |

**Latency drift** = (mean latency of the rows inserted in this run − mean latency of all Silver rows before this run) ÷ baseline. It is a simple, explainable check. A production version would compare like-for-like (same provider and depth) or use a statistical test.

Run statuses: `SUCCESS` · `NO_NEW_DATA` · `DEGRADED` · `FAILED`.

---

## 📊 Dashboard

**Tab 1 · Business Objectives** (auto-refresh)
* KPI row: requests, total spend, mean latency, *Gold refreshed X s ago* (your proof that it is live).
* **Obj 1:** grouped bars of average latency per provider × depth, plus a "fastest per depth" line.
* **Obj 2:** daily spend by language group (days without traffic show as gaps, never fake lines), a **Latest day** panel and a 🇩🇪 German-spend metric. This is where the spike shows up.
* A table view of both Gold tables, for accessibility and exact numbers.

**Tab 2 · Pipeline Observability** (auto-refresh)
* Status banner, a source-offline banner, and a stale-orchestrator warning.
* Row counts for every layer.
* Alert cards: duplicate rate (> 5 %), null rate, latency drift (> ±20 %).
* Trend charts for duplicate % and drift % with threshold lines.
* Schema drift & failed-file log, the last 25 runs, and the event log of the last run.

Auto-refresh uses `st.fragment(run_every=…)`, so only the tab content re-runs and the page never flickers.

---

## ⚙️ Configuration

Everything lives in `.env` (see `.env.example`):

| Variable | Default | Meaning |
|---|---|---|
| `POLL_INTERVAL_SECONDS` | 60 | orchestrator cycle |
| `DASHBOARD_REFRESH_SECONDS` | 10 | dashboard auto-refresh |
| `DUPLICATE_ALERT_PCT` | 5 | duplicate alert threshold |
| `LATENCY_DRIFT_ALERT_PCT` | 20 | drift alert threshold (±) |
| `SOURCE_RETRY_ATTEMPTS` | 3 | retries before degrading |
| `WILDCHAT_TARGET_ROWS` | 1000000 | rows pulled into MinIO |
| `TELEMETRY_ROWS` | 1050000 | synthetic telemetry rows |
| `HF_TOKEN` | – | optional, raises Hugging Face rate limits |

Token prices are in `pipeline/config.py → PRICING` and are **illustrative**. Put your real contract prices there.

All scripts also run **from your laptop** (outside Docker): the defaults point to `localhost:9000 / 5433 / 5434`.

```bash
pip install -r requirements.txt
python orchestrator.py --once
streamlit run app.py
```

---

## 📏 Performance (measured)

Measured on a 2-vCPU test box (PostgreSQL 16, S3 emulator), using `--mock` data of the same size and shape:

| Step | Rows | Time |
|---|---|---|
| Upload WildChat-shaped Parquet to S3 | 1,000,000 (27.7 MB) | 2 s |
| Generate + load telemetry into source PG | 1,050,000 | 18 s |
| **First full orchestrator run** (bronze → silver → gold) | 1M + 1.05M → 1,034,250 silver | **40 s** |
| Incremental run after the 5,000-row spike | 5,000 | **≈ 1 s** |
| Idle run (no new data) | 0 | 0.3 s |
| Source offline run (3 retries) | – | 3 s with 1 s base backoff (14 s with the default 2 s) |

The real Hugging Face download depends on your bandwidth; only the 5 metadata columns are fetched.

---

## 🧯 Troubleshooting

* **`pull access denied for minio/minio`**: MinIO Inc. deleted its community images from Docker Hub in September 2026 (and quay.io no longer allows anonymous pulls). This project therefore uses `pgsty/minio`, a community-maintained fork with the same S3 API and `MINIO_*` settings. To use another image, set `MINIO_IMAGE` in `.env`.
* **Setup says parts already exist**: it is idempotent. Use `-e SETUP_ARGS=--force` to re-upload.
* **Start completely fresh**: `docker compose down -v` (deletes all volumes), then repeat the quick start.
* **Hugging Face rate limit / 429**: set `HF_TOKEN` in `.env`.
* **Port already in use**: another project's containers probably hold 5433 / 5434 / 8501. Find them with `docker ps --format "table {{.Names}}\t{{.Ports}}"` and stop them with `docker stop <name>`, or change the left side of the port mappings in `docker-compose.yml`.
* **`warehouse unreachable … could not translate host name` right after start-up**: the orchestrator started before the warehouse was ready. It skips that run and succeeds on the next one; nothing to do.
* **Dashboard says "Gold tables are empty"** after `./demo.sh reset`: the first full run takes 1–2 minutes; the page refreshes itself.
* **Dates in the dashboard**: WildChat itself only covers 2023 to July 2025. The synthetic telemetry is placed on a continuous timeline up to today (`--timeline stretch`); see [Source 2](#source-2--synthetic-router-telemetry-in-postgresql-scriptsgenerate_telemetrypy). Times in the observability log are UTC.
* **VS Code shows "Import pandas could not be resolved"**: harmless. The code runs inside Docker, where the libraries are installed.

---

## 📚 Citations

* Zhao, W., Ren, X., Hessel, J., Cardie, C., Choi, Y., & Deng, Y. (2024). **WildChat: 1M ChatGPT Interaction Logs in the Wild.** *ICLR 2024.* arXiv:2405.01470. https://arxiv.org/abs/2405.01470
* Dataset `allenai/WildChat-1M` (ODC-BY): https://huggingface.co/datasets/allenai/WildChat-1M (public split: 837,989 conversations)
* Dataset `allenai/WildChat-4.8M` (ODC-BY): https://huggingface.co/datasets/allenai/WildChat-4.8M (used only to top up to 1,000,000 rows)
* Medallion architecture (bronze / silver / gold), Databricks glossary: https://www.databricks.com/glossary/medallion-architecture
* PostgreSQL MVCC (why transactional Gold rebuilds are invisible to readers): https://www.postgresql.org/docs/16/mvcc-intro.html
* PostgreSQL advisory locks: https://www.postgresql.org/docs/16/explicit-locking.html#ADVISORY-LOCKS
* Apache Parquet (columnar format, column projection): https://parquet.apache.org/docs/
* Streamlit fragments (`run_every` auto-refresh): https://docs.streamlit.io/develop/api-reference/execution-flow/st.fragment

```bibtex
@inproceedings{zhao2024wildchat,
  title     = {WildChat: 1M ChatGPT Interaction Logs in the Wild},
  author    = {Zhao, Wenting and Ren, Xiang and Hessel, Jack and Cardie, Claire and Choi, Yejin and Deng, Yuntian},
  booktitle = {The Twelfth International Conference on Learning Representations},
  year      = {2024}
}
```

---

### ⚡ Key takeaways
* 🥉 **Bronze never forgets**, 🥈 **Silver makes it trustworthy**, 🥇 **Gold makes it useful**.
* 🔖 **Watermarks + same-transaction commits = exactly-once** incremental loads.
* 🛡 Failures **degrade** the pipeline, they never **break** it: old Gold stays on screen.
* 🩺 Every run writes its own health record, so the dashboard can tell you *when to worry*.
