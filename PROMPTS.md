# AI tool usage and prompts

As required by the project instructions, this file lists the prompts given to an AI code-generating tool during development.

* **Tool:** Claude (Anthropic), used through the Claude app with a project workspace.
* **How it was used:** the tool generated the initial code base (Docker setup, data scripts, medallion pipeline, orchestrator, Streamlit dashboard, README) from the main prompt below. It then helped with setup on my machine, debugging, and later changes, which are listed as follow-up prompts.
* **My own work:** defining the use case and requirements, running and testing the full system on my own machine (MacBook Air, real WildChat data), fixing environment issues, verifying every demo (spike, schema drift, source outage), and checking the results.

---

## 1. Main prompt (project specification)

> Act as a Senior Data Engineer. Build a complete, local-first Docker Data Engineering project called "Multi-Model LLM Router & Token Cost Optimizer" that meets all of these specifications:
>
> 1. Data Sources (1M+ rows each):
>    - Source 1 (Real Data in MinIO S3): A Python setup script using Hugging Face `datasets` (streaming or parquet) to pull 1,000,000 rows of metadata (`conversation_hash`, `timestamp`, `turn`, `language`, `country`) from `allenai/WildChat-1M` (excluding raw text arrays so disk size stays under 150MB) and upload it as Parquet files to MinIO.
>    - Source 2 (Synthetic Data in PostgreSQL): A Python generator script that creates 1,000,000+ matching rows in a PostgreSQL `source_telemetry` table joined via `conversation_hash`, with columns: `request_id`, `conversation_hash`, `routed_provider` ('Claude', 'Gemini', 'GPT'), `input_tokens`, `output_tokens`, `latency_ms`, `cost_usd`, and `created_at`.
>
> 2. Medallion Architecture (in PostgreSQL Warehouse):
>    - Bronze: `bronze.wildchat_raw` and `bronze.telemetry_raw` (append-only with `_ingested_at`).
>    - Silver: `silver.llm_requests_clean` (deduplicated, standardized language into 'English'/'German'/'Other', turn depth binned into '1 turn'/'2-5 turns'/'6+ turns', joined on `conversation_hash`).
>    - Gold:
>      * `gold.obj1_avg_latency`: AVG(`latency_ms`) by `routed_provider` and `turn_depth_bucket`.
>      * `gold.obj2_daily_spend`: SUM(`cost_usd`) by `date` and `language_group`.
>      * `gold.observability_metrics`: Tracks ingested rows, duplicate %, null %, mean latency drift, and pipeline status logs.
>
> 3. Orchestration & Live Testing:
>    - A Python orchestrator (`orchestrator.py`) polling every 60 seconds to process new data end-to-end.
>    - A demo script (`demo_inject_spike.py`) that inserts 5,000 new high-token German requests so I can prove the dashboard updates automatically within 1 minute.
>
> 4. Robustness & Observability:
>    - Handle schema drift (unexpected extra column in MinIO Parquet/CSV) without crashing.
>    - Handle Source PostgreSQL going offline temporarily with retries and graceful degradation (preserving existing Gold tables).
>    - Streamlit dashboard (`app.py`) with 2 tabs: "Business Objectives" (auto-refreshing charts for Obj 1 & Obj 2) and "Pipeline Observability" (layer counts, duplicate rate alert > 5%, and latency drift detection).
>
> Provide: directory tree, `docker-compose.yml`, setup/data scripts, pipeline scripts, Streamlit app, and a detailed `README.md` with architecture diagram, citations, and live demo commands.

---

## 2. Follow-up prompts (in order)

**Setup and running**
* "I downloaded the file, guide me from here." / "In VS Code."
* (Shared error screenshots) `pull access denied for minio/minio` → the MinIO image was switched to the community fork `pgsty/minio`.
* (Shared error screenshots) `port is already allocated` (5434, 8501) → stopped containers from another project.
* "Which data source are we using?"
* (Shared screenshot) The WildChat download crashed at Python shutdown after the upload had finished → the telemetry generator was run separately, and the download script was fixed to exit cleanly.
* "Help me to run the project in VS Code, give the commands."

**Dates / timeline**
* "I need 2026." → the synthetic telemetry was moved to the present.
* "But the dataset has till 2026." → checked: WildChat only covers 2023 to July 2025.
* "Then make synthetic data till that date." → added a `--timeline` option (`stretch` / `shift` / `original`).
* "Is the synthetic data date matchable to the date from the dataset? Just check it." → checked: with `stretch` the join by `conversation_hash` is correct, but the request dates are not aligned with the conversation dates (documented as a trade-off).
* "Will the graph flow till 2026?"

**Understanding and demos**
* "Explain me the project."
* "What is this spike thing?" / "Where is it in the code?"
* "Still German is in spike, how to return to normal?" / "Do I have to run the code every time?" → created `demo.sh`.
* "If there is a power outage, how should I create the outage? Manually, a simulation panel, or is it built in?"
* "If there is a power shutdown or the data doesn't come in a proper way, where is the data stored?" / "I want to show him visually." → added the power-cut demo (`./demo.sh powercut`) and documented the Docker volumes.
* "Where is the dataset we downloaded from online?" / "If the professor asks where we stored it, I have to show him visually."
* "Help me to add the synthetic data to PostgreSQL." / "I have installed the extension, guide me to check or add through the extension." (VS Code PostgreSQL extension)
* "Is my project complete?"
* "Want me to send the updated README?" → "yes"
* "Does this project have all these criteria?" (shared the course instruction slides)

**Considered and rejected**
* Asked whether a live tab could query Claude, GPT and Gemini with real API keys and show token usage and limits. Decided: "No, we stick with the old one."
