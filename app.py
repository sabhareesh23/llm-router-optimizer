"""Streamlit dashboard — Multi-Model LLM Router & Token Cost Optimizer.

Tab 1  Business Objectives     Obj 1 latency by provider x depth, Obj 2 daily spend
Tab 2  Pipeline Observability  layer counts, duplicate alert (> 5 %), latency drift

Both tabs auto-refresh every DASHBOARD_REFRESH_SECONDS via st.fragment(run_every=...).
The dashboard reads ONLY gold.* (+ meta.file_manifest for the drift log).
"""
from __future__ import annotations

import json
from datetime import datetime, timezone

import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
import psycopg2
import streamlit as st

from pipeline import config

REFRESH = f"{config.DASHBOARD_REFRESH_SECONDS}s"
BUCKETS = ["1 turn", "2-5 turns", "6+ turns"]
# categorical slots 1-3 of the validated reference palette, fixed per entity
PROVIDER_COLORS = {"Claude": "#257de0", "GPT": "#f47230", "Gemini": "#00b894"}
LANG_COLORS = {"English": "#257de0", "German": "#f47230", "Other": "#00b894"}
GRID = "rgba(128,128,128,0.18)"

st.set_page_config(page_title="LLM Router Cost Optimizer", page_icon="🧭", layout="wide")


# ------------------------------------------------------------------- data --
def query(sql: str, params=None) -> pd.DataFrame:
    with psycopg2.connect(connect_timeout=5, **config.WAREHOUSE_PG) as conn, conn.cursor() as cur:
        cur.execute(sql, params)
        cols = [d[0] for d in cur.description]
        return pd.DataFrame(cur.fetchall(), columns=cols)


def style(fig: go.Figure, height: int = 380, y_title: str = "") -> go.Figure:
    fig.update_layout(height=height, margin=dict(l=10, r=10, t=30, b=10),
                      legend=dict(orientation="h", y=1.08, x=0, title=None),
                      plot_bgcolor="rgba(0,0,0,0)", paper_bgcolor="rgba(0,0,0,0)",
                      hovermode="x unified" if fig.data and fig.data[0].type == "scatter" else "closest")
    fig.update_xaxes(showgrid=False, title=None)
    fig.update_yaxes(gridcolor=GRID, zeroline=False, title=y_title)
    return fig


def warehouse_error(exc: Exception) -> None:
    st.error(f"⚠️ Warehouse not reachable — showing nothing until it is back. ({exc.__class__.__name__})")


# ============================================================== HEADER =====
st.title("🧭 Multi-Model LLM Router & Token Cost Optimizer")
st.caption("WildChat metadata (MinIO) ⨝ router telemetry (PostgreSQL) → bronze → silver → gold · "
           f"auto-refresh every {config.DASHBOARD_REFRESH_SECONDS}s · costs use illustrative token prices")

tab_biz, tab_obs = st.tabs(["📈 Business Objectives", "🩺 Pipeline Observability"])


# ================================================== TAB 1 — BUSINESS =======
@st.fragment(run_every=REFRESH)
def business_tab() -> None:
    try:
        lat = query("SELECT * FROM gold.obj1_avg_latency")
        spend = query("SELECT * FROM gold.obj2_daily_spend ORDER BY date")
    except Exception as exc:
        warehouse_error(exc)
        return
    if lat.empty:
        st.info("⏳ Gold tables are empty — the orchestrator is still running its first load.")
        return

    lat["avg_latency_ms"] = lat["avg_latency_ms"].astype(float)
    spend["total_cost_usd"] = spend["total_cost_usd"].astype(float)
    spend["date"] = pd.to_datetime(spend["date"])
    total_req = int(lat["request_count"].sum())
    w_avg = (lat["avg_latency_ms"] * lat["request_count"]).sum() / total_req
    refreshed = pd.to_datetime(lat["refreshed_at"].max()).tz_convert("UTC")

    c1, c2, c3, c4 = st.columns(4)
    c1.metric("Requests in Silver", f"{total_req:,}")
    c2.metric("Total spend", f"${spend['total_cost_usd'].sum():,.0f}")
    c3.metric("Mean latency", f"{w_avg:,.0f} ms")
    c4.metric("Gold refreshed", refreshed.strftime("%H:%M:%S UTC"),
              f"{(datetime.now(timezone.utc) - refreshed).total_seconds():.0f}s ago", delta_color="off")

    # ---------------- Objective 1 -------------------------------------------
    st.subheader("🎯 Objective 1 — Average latency by provider and conversation depth")
    fig = px.bar(lat, x="turn_depth_bucket", y="avg_latency_ms", color="routed_provider",
                 barmode="group", category_orders={"turn_depth_bucket": BUCKETS,
                                                   "routed_provider": list(PROVIDER_COLORS)},
                 color_discrete_map=PROVIDER_COLORS, custom_data=["request_count"],
                 text_auto=".0f")
    fig.update_traces(marker_line_width=0, textposition="outside", cliponaxis=False,
                      hovertemplate="%{x}<br>avg %{y:,.0f} ms<br>%{customdata[0]:,} requests<extra></extra>")
    fig.update_layout(bargap=0.25, bargroupgap=0.08)
    st.plotly_chart(style(fig, y_title="avg latency (ms)"), width="stretch")
    best = lat.loc[lat.groupby("turn_depth_bucket")["avg_latency_ms"].idxmin()].set_index("turn_depth_bucket")
    st.caption("⚡ Fastest per depth: " + " · ".join(
        f"**{b}** → {best.loc[b, 'routed_provider']} ({best.loc[b, 'avg_latency_ms']:,.0f} ms)"
        for b in BUCKETS if b in best.index))

    # ---------------- Objective 2 -------------------------------------------
    st.subheader("💶 Objective 2 — Daily spend by language group")
    left, right = st.columns([3, 1])
    with left:
        window = st.radio("Window", ["Full history", "Last 30 days"], horizontal=True,
                          key="spend_window", label_visibility="collapsed")
        # pivot onto a complete calendar so days without traffic show as GAPS, not as fake slopes
        wide = spend.pivot_table(index="date", columns="language_group", values="total_cost_usd", aggfunc="sum")
        wide = wide.reindex(pd.date_range(wide.index.min(), wide.index.max(), freq="D"))
        if window == "Last 30 days":
            wide = wide[wide.index > wide.index.max() - pd.Timedelta(days=30)]
        fig2 = go.Figure()
        for lang, color in LANG_COLORS.items():
            if lang not in wide:
                continue
            s = wide[lang]
            fig2.add_scatter(x=s.index, y=s, name=lang, mode="lines", line=dict(color=color, width=2),
                             connectgaps=False, hovertemplate=f"{lang}: $%{{y:,.2f}}<extra></extra>")
            # isolated days (e.g. today's live spike) would be invisible as a line -> mark them
            iso = s[s.notna() & s.shift(1).isna() & s.shift(-1).isna()]
            if len(iso):
                fig2.add_scatter(x=iso.index, y=iso, mode="markers", showlegend=False, hoverinfo="skip",
                                 marker=dict(color=color, size=9, line=dict(color="white", width=2)))
        st.plotly_chart(style(fig2, y_title="spend (USD)").update_yaxes(rangemode="tozero"), width="stretch")
    with right:
        last_day = spend["date"].max()
        snap = spend[spend["date"] == last_day]
        st.markdown(f"**Latest day:** {last_day:%Y-%m-%d}")
        fig3 = px.bar(snap, x="language_group", y="total_cost_usd", color="language_group",
                      color_discrete_map=LANG_COLORS, text_auto="$,.0f",
                      category_orders={"language_group": list(LANG_COLORS)})
        fig3.update_traces(marker_line_width=0, textposition="outside", cliponaxis=False,
                           hovertemplate="%{x}: $%{y:,.2f}<extra></extra>")
        fig3.update_layout(showlegend=False)
        st.plotly_chart(style(fig3, height=330, y_title="spend (USD)"), width="stretch")
        g = snap.loc[snap["language_group"] == "German", "total_cost_usd"]
        st.metric("🇩🇪 German spend, latest day", f"${(g.iloc[0] if len(g) else 0):,.2f}")

    with st.expander("Table view"):
        st.dataframe(lat.sort_values(["turn_depth_bucket", "routed_provider"]), hide_index=True)
        st.dataframe(spend.sort_values("date", ascending=False).head(90), hide_index=True)


# ============================================ TAB 2 — OBSERVABILITY ========
STATUS_ICON = {"SUCCESS": "🟢", "NO_NEW_DATA": "⚪", "DEGRADED": "🟠", "FAILED": "🔴"}


@st.fragment(run_every=REFRESH)
def observability_tab() -> None:
    try:
        runs = query("SELECT * FROM gold.observability_metrics ORDER BY run_started_at DESC LIMIT 200")
        drift = query("""SELECT object_key, status, rows_loaded, extra_columns, missing_columns, error, loaded_at
                         FROM meta.file_manifest
                         WHERE status = 'FAILED' OR cardinality(extra_columns) > 0
                            OR cardinality(missing_columns) > 0
                         ORDER BY loaded_at DESC LIMIT 50""")
    except Exception as exc:
        warehouse_error(exc)
        return
    if runs.empty:
        st.info("⏳ No pipeline runs recorded yet.")
        return

    last = runs.iloc[0]
    age = (datetime.now(timezone.utc) - pd.to_datetime(last["run_started_at"])).total_seconds()

    # ---------------- status banners -----------------------------------------
    banner = f"{STATUS_ICON.get(last['status'], '❔')} Last run **{last['status']}** {age:.0f}s ago · {last['message']}"
    {"SUCCESS": st.success, "NO_NEW_DATA": st.info, "DEGRADED": st.warning,
     "FAILED": st.error}.get(last["status"], st.info)(banner)
    if last["source_db_status"] == "DOWN":
        st.warning("🔌 **Source PostgreSQL is offline.** Retries exhausted; telemetry ingest skipped. "
                   "Gold tables are preserved and the dashboard keeps serving the last good data.")
    if age > 3 * config.POLL_INTERVAL_SECONDS:
        st.error(f"⏱️ No orchestrator run for {age / 60:.1f} min — is the orchestrator container running?")

    # ---------------- layer counts -------------------------------------------
    st.subheader("🥉🥈🥇 Rows per layer")
    cols = st.columns(6)
    for col, (label, key) in zip(cols, [
        ("Bronze · WildChat", "bronze_wildchat_count"), ("Bronze · Telemetry", "bronze_telemetry_count"),
        ("Silver · Conversations", "silver_conversations_count"), ("Silver · Requests", "silver_requests_count"),
        ("Silver · Orphan backlog", "orphan_backlog_count"), ("Gold · Obj2 rows", "gold_obj2_rows")]):
        v = last[key]
        col.metric(label, f"{int(v):,}" if pd.notna(v) else "—")

    # ---------------- data-quality alerts (last run that saw data) ----------
    data_runs = runs[runs["batch_rows_evaluated"] > 0]
    st.subheader("🚨 Data-quality alerts")
    a1, a2, a3 = st.columns(3)
    if data_runs.empty:
        a1.info("No telemetry batches evaluated yet.")
    else:
        dr = data_runs.iloc[0]
        dup = float(dr["duplicate_pct"] or 0)
        (a1.error if dup > config.DUPLICATE_ALERT_PCT else a1.success)(
            f"**Duplicate rate {dup:.2f}%** (alert > {config.DUPLICATE_ALERT_PCT:g}%)  \n"
            f"{int(dr['duplicate_rows']):,} of {int(dr['batch_rows_evaluated']):,} rows · "
            f"{pd.to_datetime(dr['run_started_at']):%H:%M:%S}")
        a2.info(f"**Null rate {float(dr['null_pct'] or 0):.2f}%**  \n"
                f"{int(dr['null_rows']):,} rows with ≥1 null · {int(dr['invalid_rows']):,} invalid dropped")
        d = dr["latency_drift_pct"]
        if pd.isna(d):
            a3.info("**Latency drift** — no baseline yet (first load)")
        else:
            d = float(d)
            (a3.error if abs(d) > config.LATENCY_DRIFT_ALERT_PCT else a3.success)(
                f"**Latency drift {d:+.1f}%** (alert > ±{config.LATENCY_DRIFT_ALERT_PCT:g}%)  \n"
                f"batch {float(dr['batch_mean_latency_ms']):,.0f} ms vs baseline "
                f"{float(dr['baseline_mean_latency_ms']):,.0f} ms")

    # ---------------- trends --------------------------------------------------
    hist = data_runs.sort_values("run_started_at").tail(50).copy()
    if not hist.empty:
        hist["run"] = pd.to_datetime(hist["run_started_at"]).dt.strftime("%m-%d %H:%M:%S")
        c1, c2 = st.columns(2)
        with c1:
            st.markdown("**Duplicate % per batch**")
            f = px.bar(hist, x="run", y=hist["duplicate_pct"].astype(float))
            f.update_traces(marker_color="#257de0", marker_line_width=0,
                            hovertemplate="%{x}<br>%{y:.2f}%<extra></extra>")
            f.add_hline(y=config.DUPLICATE_ALERT_PCT, line_dash="dash", line_color="#ec4647",
                        annotation_text=f"alert {config.DUPLICATE_ALERT_PCT:g}%")
            st.plotly_chart(style(f, 300, "duplicate %"), width="stretch")
        with c2:
            st.markdown("**Mean-latency drift vs baseline**")
            h2 = hist.dropna(subset=["latency_drift_pct"])
            f = px.bar(h2, x="run", y=h2["latency_drift_pct"].astype(float))
            f.update_traces(marker_color="#257de0", marker_line_width=0,
                            hovertemplate="%{x}<br>%{y:+.1f}%<extra></extra>")
            for y in (config.LATENCY_DRIFT_ALERT_PCT, -config.LATENCY_DRIFT_ALERT_PCT):
                f.add_hline(y=y, line_dash="dash", line_color="#ec4647")
            st.plotly_chart(style(f, 300, "drift %"), width="stretch")

    # ---------------- schema drift + run log ---------------------------------
    st.subheader("🧬 Schema drift & file log")
    if drift.empty:
        st.caption("No schema drift or failed files detected.")
    else:
        st.dataframe(drift, hide_index=True, width="stretch")

    st.subheader("📜 Recent runs")
    show = runs.head(25)[["run_started_at", "status", "source_db_status", "duration_s",
                          "wildchat_rows_ingested", "telemetry_rows_ingested", "silver_rows_inserted",
                          "duplicate_pct", "null_pct", "latency_drift_pct", "schema_drift_files", "message"]]
    st.dataframe(show, hide_index=True, width="stretch")
    with st.expander(f"Event log of last run ({str(last['run_id'])[:8]})"):
        ev = last["events"]
        ev = json.loads(ev) if isinstance(ev, str) else (ev or [])
        st.code("\n".join(ev) or "(no events)", language="text")


with tab_biz:
    business_tab()
with tab_obs:
    observability_tab()
