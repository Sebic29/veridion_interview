"""
Veridion Pipeline Dashboard

Reads quality_report.json and before_after_report.json from data/output/{date}/
and renders a live summary of the latest (or any selected) pipeline run.
"""
import json
import os
from datetime import datetime
from pathlib import Path

import pandas as pd
import plotly.graph_objects as go
import streamlit as st

# ── Config ────────────────────────────────────────────────────────────────────
PROJECT_ROOT = Path(__file__).parent
OUTPUT_DIR   = PROJECT_ROOT / "data" / "output"

CRITICAL_CHECKS = {
    "Sanity", "Traceability", "Null Degradation",
    "Enrichment", "Brand Conflicts", "Large Clusters",
}

st.set_page_config(
    page_title="Veridion Pipeline Dashboard",
    page_icon="🔍",
    layout="wide",
)

SIGNAL_FILE = OUTPUT_DIR / "last_run.json"


@st.cache_data(ttl=5)
def get_last_run_signal() -> dict:
    if SIGNAL_FILE.exists():
        with open(SIGNAL_FILE) as f:
            return json.load(f)
    return {}


# Auto-reload every 10 seconds while a pipeline is potentially running.
# Streamlit re-executes the script on each tick, picks up new last_run.json
# written by DAG 3, and the run selector updates automatically.
st_autorefresh = None
try:
    from streamlit_autorefresh import st_autorefresh
    st_autorefresh(interval=10_000, key="pipeline_refresh")
except ImportError:
    pass


# ── Data loading ──────────────────────────────────────────────────────────────
def get_runs() -> list[str]:
    if not OUTPUT_DIR.exists():
        return []
    runs = sorted(
        [d.name for d in OUTPUT_DIR.iterdir()
         if d.is_dir() and (d / "quality_report.json").exists()],
        reverse=True,
    )
    return runs


def load_run(date_str: str) -> tuple[list[dict], dict]:
    run_dir = OUTPUT_DIR / date_str
    with open(run_dir / "quality_report.json") as f:
        checks = json.load(f)
    with open(run_dir / "before_after_report.json") as f:
        comparison = json.load(f)
    return checks, comparison



# ── Sidebar ───────────────────────────────────────────────────────────────────
st.sidebar.title("🔍 Veridion Pipeline")
st.sidebar.markdown("---")

runs = get_runs()
if not runs:
    st.error("No pipeline runs found in data/output/. Run the pipeline first.")
    st.stop()

def get_run_label(run_folder: str) -> str:
    try:
        report_path = OUTPUT_DIR / run_folder / "before_after_report.json"
        with open(report_path) as f:
            data = json.load(f)
        ts = data.get("completed_at", run_folder)
        return ts.replace("_", " ").replace("-", "/", 2).replace("-", ":", 1)
    except Exception:
        return run_folder

run_labels = {r: get_run_label(r) for r in runs}
selected = st.sidebar.selectbox(
    "Pipeline run",
    runs,
    index=0,
    format_func=lambda r: run_labels[r],
)
checks, comparison = load_run(selected)

st.sidebar.markdown("---")
st.sidebar.caption(f"**{len(runs)}** run(s) available")

signal = get_last_run_signal()
if signal:
    st.sidebar.success(f"Last pipeline run: **{signal.get('last_run_date')}**")
    st.sidebar.caption(f"Completed at: {signal.get('completed_at', '')[:19]} UTC")
else:
    st.sidebar.caption("Watching for pipeline updates every 10s...")

# ── Header ────────────────────────────────────────────────────────────────────
st.title("Veridion Product Deduplication Pipeline")
st.caption(f"Run: **{run_labels[selected]}**  ·  Output: `data/output/{selected}/`")
st.markdown("---")

# ── Top KPI row ───────────────────────────────────────────────────────────────
rows      = comparison["rows"]
dedup     = comparison["deduplication"]
nulls     = comparison["null_rates_pct"]

passed    = sum(1 for c in checks if c.get("passed"))
total     = len(checks)
critical_failed = [c for c in checks if c["check"] in CRITICAL_CHECKS and not c.get("passed")]
gate_ok   = len(critical_failed) == 0

col1, col2, col3, col4, col5, col6 = st.columns(6)

col1.metric("Input rows",          f"{rows['before_cleaning']:,}")
col2.metric("Output rows",         f"{rows['after_pipeline']:,}",
            delta=f"-{rows['removed']:,} removed", delta_color="inverse")
col3.metric("Duplicate clusters",  f"{dedup['clusters_found']}")
col4.metric("Rows removed",        f"{rows['removed']:,}")
col5.metric("Deduplication rate",  f"{rows['removal_pct']}%")
col6.metric(
    "Quality gate",
    "✅ Passed" if gate_ok else "❌ Failed",
    delta=f"{passed}/{total} checks passed",
    delta_color="normal" if gate_ok else "inverse",
)

st.markdown("---")

# ── Two-column layout ─────────────────────────────────────────────────────────
left, right = st.columns([1, 1], gap="large")

# ── Quality checks ────────────────────────────────────────────────────────────
with left:
    st.subheader("Quality Checks")

    for check in checks:
        name     = check["check"]
        passed_c = check.get("passed", True)
        message  = check.get("message", "")
        is_crit  = name in CRITICAL_CHECKS

        if passed_c:
            icon, colour = "✅", "normal"
        elif not is_crit:
            icon, colour = "⚠️", "off"
        else:
            icon, colour = "❌", "inverse"

        with st.expander(f"{icon}  {name}"):
            st.caption(message)
            details = check.get("details")
            if isinstance(details, dict) and details:
                st.json(details)
            elif isinstance(details, list) and details:
                st.dataframe(pd.DataFrame(details), use_container_width=True)

# ── Deduplication progress ────────────────────────────────────────────────────
with right:
    st.subheader("Deduplication Progress")
    st.caption("Row count before and after the pipeline — the gap shows duplicates removed.")

    total_in  = rows["before_cleaning"]
    total_out = rows["after_pipeline"]
    removed   = rows["removed"]
    rate      = rows["removal_pct"]

    stages = ["Input", "After Deduplication"]

    fig = go.Figure()

    # Flat reference line at input level (top of the "removed" area)
    fig.add_scatter(
        x=stages,
        y=[total_in, total_in],
        mode="lines",
        line=dict(color="rgba(220,80,60,0.55)", width=2, dash="dot"),
        name=f"Removed: {removed:,} rows ({rate}%)",
        hoverinfo="skip",
    )

    # Main retained-rows line — fills the area between itself and the reference line
    fig.add_scatter(
        x=stages,
        y=[total_in, total_out],
        fill="tonexty",
        fillcolor="rgba(220,80,60,0.12)",
        mode="lines+markers",
        line=dict(color="#00CC96", width=3),
        marker=dict(size=13, color="#00CC96"),
        name="Retained rows",
    )

    # Explicit annotations keep labels fully inside the chart area
    fig.add_annotation(
        x="Input", y=total_in,
        text=f"<b>{total_in:,}</b>",
        showarrow=False, yshift=-22,
        font=dict(size=13, color="#00CC96"),
    )
    fig.add_annotation(
        x="After Deduplication", y=total_out,
        text=f"<b>{total_out:,}</b>",
        showarrow=False, yshift=18,
        font=dict(size=13, color="#00CC96"),
    )

    fig.update_layout(
        yaxis_title="Row count",
        yaxis=dict(range=[0, total_in * 1.18]),
        margin=dict(t=30, b=30, l=10, r=10),
        height=320,
        legend=dict(orientation="h", yanchor="bottom", y=1.02, xanchor="right", x=1),
    )
    st.plotly_chart(fig, use_container_width=True)



# ── Footer ────────────────────────────────────────────────────────────────────
st.markdown("---")
st.caption("Data source: `data/output/{date}/quality_report.json` · `before_after_report.json`")
