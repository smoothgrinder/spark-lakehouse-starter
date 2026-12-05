"""View 4 — Pipeline & Data Quality Health.

Reads strictly from the DQ layer:
- `dq/dq_audit_results` (every executed check: PASS / WARN / FAIL, failed and total counts);
- `silver_quarantine/*` (row-level `dq_reasons` of quarantined records).

Metric logic lives in `reporting.dq_metrics` (pure pandas, unit-tested).
"""

from __future__ import annotations

from datetime import date

import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
import streamlit as st

from reporting import dq_metrics as m
from reporting.db import list_delta_tables, query_delta, read_delta_table

AUDIT_TABLE = "dq/dq_audit_results"
QUARANTINE_DIR = "silver_quarantine"
QUARANTINE_THRESHOLD_PCT = 8.0
STATUS_COLORS = {"PASS": "#2e7d32", "WARN": "#f9a825", "FAIL": "#c62828"}
STATUS_RANK = {"PASS": 0, "WARN": 1, "FAIL": 2}

KPI_DEFINITIONS: list[tuple[str, str]] = [
    (
        "Checks executed",
        "Check executions in the filter. The audit keeps the latest run per "
        "(batch_date, layer, table), so re-runs never double-count.",
    ),
    (
        "PASS / WARN / FAIL",
        "PASS = no violation. WARN = soft check violated (logged, pipeline continues). "
        "FAIL = hard (ERROR) check violated: the job and the layer gate stop.",
    ),
    ("Pass rate", "PASS / checks executed x 100."),
    (
        "Rows ingested",
        "Sum of total_count of the Bronze non_empty_partition checks "
        "(= rows in the day's Bronze partitions).",
    ),
    (
        "Rows valid / quarantined",
        "From the Silver quarantine_ratio_* checks: quarantined = failed_count, "
        "valid = total_count - failed_count.",
    ),
    (
        "Quarantine %",
        "quarantined / (valid + quarantined) x 100. Soft threshold 8 % (assignment 4.3).",
    ),
    (
        "Failed rows % (by rule)",
        "Sum of failed_count / sum of total_count of the violated executions of the rule.",
    ),
    ("Gate outcome (by run)", "BLOCKED if the run has at least one FAIL, otherwise PASSED."),
    (
        "Quarantine reasons",
        "Count of each reason in dq_reasons of the silver_quarantine/* tables "
        "(a row can have several reasons).",
    ),
]


@st.cache_data(ttl=60, show_spinner="Loading dq_audit_results ...")
def load_audit() -> pd.DataFrame:
    return m.prepare_audit(read_delta_table(AUDIT_TABLE))


@st.cache_data(ttl=60, show_spinner="Loading quarantine reasons ...")
def load_quarantine_reasons(start: date, end: date) -> pd.DataFrame:
    """Reason counts per quarantine table for `_batch_date` in [start, end]."""
    frames: list[pd.DataFrame] = []
    sql = (
        "SELECT reason, COUNT(*) AS reason_count FROM ("
        " SELECT unnest(dq_reasons) AS reason FROM {table}"
        f" WHERE _batch_date BETWEEN DATE '{start.isoformat()}' AND DATE '{end.isoformat()}'"
        ") GROUP BY reason"
    )
    for rel_path in list_delta_tables(QUARANTINE_DIR):
        try:
            df = query_delta(rel_path, sql)
        except Exception:  # noqa: BLE001 - a table without dq_reasons must not break the view
            continue
        if df is not None and not df.empty:
            frames.append(df.assign(quarantine_table=rel_path.split("/", 1)[1]))
    if not frames:
        return pd.DataFrame(columns=["quarantine_table", "reason", "reason_count"])
    return pd.concat(frames, ignore_index=True)[["quarantine_table", "reason", "reason_count"]]


def _date_range(audit: pd.DataFrame) -> tuple[date, date]:
    lo, hi = audit["batch_date"].min(), audit["batch_date"].max()
    picked = st.date_input("Batch date range", value=(lo, hi), min_value=lo, max_value=hi)
    if isinstance(picked, tuple) and len(picked) == 2:
        return picked[0], picked[1]
    return lo, hi  # the user is still picking the end date


def _filters(audit: pd.DataFrame) -> pd.DataFrame:
    c1, c2, c3 = st.columns([2, 2, 3])
    with c1:
        start, end = _date_range(audit)
    present_layers = [layer for layer in m.LAYERS if layer in set(audit["layer"])]
    with c2:
        layers = st.multiselect("Layer", present_layers, default=present_layers)
    candidate_tables = sorted(audit.loc[audit["layer"].isin(layers), "table_name"].unique())
    with c3:
        tables = st.multiselect(
            "Table", candidate_tables, default=[], placeholder="All tables of the selected layers"
        )
    return m.filter_audit(audit, start=start, end=end, layers=layers, tables=tables or None).assign(
        _start=start, _end=end
    )


def _kpi_tiles(df: pd.DataFrame) -> None:
    k = m.kpi_summary(df)
    cols = st.columns(6)
    cols[0].metric("Checks executed", f"{k['checks']:,}")
    cols[1].metric("PASS", f"{k['pass']:,}")
    cols[2].metric("WARN", f"{k['warn']:,}")
    cols[3].metric("FAIL", f"{k['fail']:,}")
    cols[4].metric("Pass rate", "–" if k["pass_rate_pct"] is None else f"{k['pass_rate_pct']} %")
    cols[5].metric("Tables with FAIL", k["tables_with_fail"])
    st.caption(
        f"{k['batch_dates']} batch date(s) in the filter; latest batch date: "
        f"{k['latest_batch_date'] or '–'}."
    )


def _ingested_vs_quarantined(df: pd.DataFrame) -> None:
    st.markdown("#### Daily rows ingested vs. quarantined")
    daily = m.daily_ingested_vs_quarantined(df)
    if daily.empty:
        st.info("No Bronze ingestion or Silver quarantine checks in the current filter.")
        return
    long = daily.melt(
        id_vars="batch_date",
        value_vars=["bronze_rows_ingested", "silver_valid", "silver_quarantined"],
        var_name="metric",
        value_name="rows",
    )
    fig = px.bar(
        long,
        x="batch_date",
        y="rows",
        color="metric",
        barmode="group",
        labels={"batch_date": "Batch date", "rows": "Rows", "metric": ""},
        color_discrete_map={
            "bronze_rows_ingested": "#546e7a",
            "silver_valid": "#2e7d32",
            "silver_quarantined": "#c62828",
        },
    )
    st.plotly_chart(fig, use_container_width=True)

    by_table = m.quarantine_by_table(df)
    if not by_table.empty:
        fig2 = px.line(
            by_table,
            x="batch_date",
            y="quarantine_pct",
            color="table_name",
            markers=True,
            labels={"batch_date": "Batch date", "quarantine_pct": "Quarantine %", "table_name": ""},
            title="Quarantine ratio per Silver table (soft threshold 8 %)",
        )
        fig2.add_hline(
            y=QUARANTINE_THRESHOLD_PCT,
            line_dash="dash",
            line_color=STATUS_COLORS["WARN"],
            annotation_text="8 % WARN threshold",
        )
        st.plotly_chart(fig2, use_container_width=True)


def _status_history(df: pd.DataFrame) -> None:
    st.markdown("#### PASS / WARN / FAIL history")
    hist = m.status_history(df)
    if hist.empty:
        st.info("No checks in the current filter.")
        return
    fig = px.bar(
        hist,
        x="batch_date",
        y="checks",
        color="status",
        color_discrete_map=STATUS_COLORS,
        category_orders={"status": list(m.STATUSES)},
        labels={"batch_date": "Batch date", "checks": "Checks", "status": "Status"},
    )
    st.plotly_chart(fig, use_container_width=True)

    worst = (
        df.assign(_rank=df["status"].map(STATUS_RANK))
        .groupby(["table_name", "batch_date"])["_rank"]
        .max()
        .unstack()
    )
    if not worst.empty:
        heat = go.Figure(
            go.Heatmap(
                z=worst.values,
                x=[str(d) for d in worst.columns],
                y=list(worst.index),
                zmin=0,
                zmax=2,
                colorscale=[
                    [0.0, STATUS_COLORS["PASS"]],
                    [0.5, STATUS_COLORS["WARN"]],
                    [1.0, STATUS_COLORS["FAIL"]],
                ],
                showscale=False,
                hovertemplate="%{y} · %{x}<br>worst status rank %{z} (0=PASS, 1=WARN, 2=FAIL)",
            )
        )
        heat.update_layout(
            title="Worst check status per table and day",
            height=max(260, 28 * len(worst.index)),
            margin={"l": 10, "r": 10, "t": 40, "b": 10},
        )
        st.plotly_chart(heat, use_container_width=True)


def _failures_by_rule(df: pd.DataFrame) -> None:
    st.markdown("#### DQ failures by rule & table")
    fails = m.failures_by_rule(df)
    if fails.empty:
        st.success("No WARN or FAIL checks in the current filter.")
        return
    chart = fails.assign(rule=fails["table_name"] + " · " + fails["check_name"]).melt(
        id_vars="rule", value_vars=["fail_days", "warn_days"], var_name="status", value_name="days"
    )
    chart["status"] = chart["status"].map({"fail_days": "FAIL", "warn_days": "WARN"})
    fig = px.bar(
        chart,
        x="days",
        y="rule",
        color="status",
        orientation="h",
        color_discrete_map=STATUS_COLORS,
        labels={"days": "Batch dates violated", "rule": ""},
    )
    fig.update_layout(height=max(280, 30 * fails.shape[0]), yaxis={"autorange": "reversed"})
    st.plotly_chart(fig, use_container_width=True)
    st.dataframe(fails, use_container_width=True, hide_index=True)


def _quarantine_reasons(df: pd.DataFrame) -> None:
    st.markdown("#### Quarantine reasons (`silver_quarantine/*`)")
    start, end = df["_start"].iloc[0], df["_end"].iloc[0]
    reasons = load_quarantine_reasons(start, end)
    if reasons.empty:
        st.info("No quarantined rows in the selected date range (or no quarantine tables yet).")
        return
    fig = px.bar(
        reasons.sort_values("reason_count"),
        x="reason_count",
        y="reason",
        color="quarantine_table",
        orientation="h",
        labels={"reason_count": "Rows", "reason": "", "quarantine_table": "Table"},
    )
    st.plotly_chart(fig, use_container_width=True)


def _run_history(df: pd.DataFrame) -> None:
    st.markdown("#### Run history (by orchestrator `run_id`)")
    runs = m.run_history(df)
    if runs.empty:
        st.info("No runs in the current filter.")
        return
    st.dataframe(runs, use_container_width=True, hide_index=True)


def _drill_down(df: pd.DataFrame) -> None:
    with st.expander("Audit drill-down (raw `dq_audit_results` rows)"):
        statuses = st.multiselect("Status", list(m.STATUSES), default=["WARN", "FAIL"])
        rows = df[df["status"].isin(statuses)].drop(columns=["_start", "_end"])
        st.dataframe(
            rows.sort_values(["batch_date", "layer", "table_name", "check_name"]),
            use_container_width=True,
            hide_index=True,
        )


def render() -> None:
    """Render view 4 inside the current Streamlit container."""
    st.subheader("Pipeline & Data Quality Health")
    st.caption(
        "Source: `dq/dq_audit_results` and `silver_quarantine/*` only. "
        "Every Bronze/Silver/Gold job audits its checks; the layer gates block on FAIL."
    )
    with st.expander("KPI definitions"):
        st.dataframe(
            pd.DataFrame(KPI_DEFINITIONS, columns=["KPI", "Definition (source: dq_audit_results)"]),
            use_container_width=True,
            hide_index=True,
        )

    audit = load_audit()
    if audit.empty:
        st.info("`dq/dq_audit_results` does not exist yet: run a Bronze job or the Airflow DAG.")
        return

    filtered = _filters(audit)
    if filtered.empty:
        st.warning("No audit rows match the filters.")
        return

    _kpi_tiles(filtered)
    st.divider()
    _ingested_vs_quarantined(filtered)
    st.divider()
    _status_history(filtered)
    st.divider()
    _failures_by_rule(filtered)
    st.divider()
    _quarantine_reasons(filtered)
    st.divider()
    _run_history(filtered)
    _drill_down(filtered)
