"""Pipeline & Data Quality Health tab (`reporting/views/dq.py`).

Reads strictly from `dq/dq_audit_results` via `reporting.db.read_delta_table`
and covers the §4.5 reporting requirements:
- Pass / Warn / Fail run history over `batch_date`
- Daily rows ingested vs. quarantined (derived from Bronze/Silver audit rows)
- Breakdown of DQ failures & warnings by rule and table
- Filterable audit log table
"""

from __future__ import annotations

import pandas as pd
import streamlit as st

from reporting.db import read_delta_table

try:
    from reporting.filters import filter_by_period
except ImportError:  # Fallback until `reporting/filters.py` is merged onto main.
    filter_by_period = None


def _prepare_audit_df(raw_df: pd.DataFrame) -> pd.DataFrame:
    df = raw_df.copy()
    df["batch_date"] = pd.to_datetime(df["batch_date"]).dt.date
    if "checked_at" in df.columns:
        df["checked_at"] = pd.to_datetime(df["checked_at"], errors="coerce")
    df["failed_count"] = pd.to_numeric(df["failed_count"], errors="coerce").fillna(0).astype(int)
    df["total_count"] = pd.to_numeric(df["total_count"], errors="coerce").fillna(0).astype(int)
    return df


def _daily_volume_summary(df: pd.DataFrame) -> pd.DataFrame:
    """Compute daily ingested vs. quarantined row totals strictly from `dq_audit_results`."""
    bronze = df[(df["layer"] == "bronze") & (df["check_name"] == "non_empty_partition")]
    if bronze.empty:
        bronze = (
            df[df["layer"] == "bronze"]
            .groupby(["batch_date", "table_name"], as_index=False)["total_count"]
            .max()
        )
    ingested_daily = (
        bronze.groupby("batch_date", as_index=False)["total_count"]
        .sum()
        .rename(columns={"total_count": "rows_ingested"})
    )

    silver_reasons = df[
        (df["layer"] == "silver")
        & df["check_name"].str.startswith("quarantine_")
        & (df["check_name"] != "quarantine_ratio")
    ]
    if not silver_reasons.empty:
        quarantined_source = silver_reasons
    else:
        quarantined_source = df[
            (df["layer"] == "silver") & (df["check_name"] == "quarantine_ratio")
        ]

    quarantined_daily = (
        quarantined_source.groupby("batch_date", as_index=False)["failed_count"]
        .sum()
        .rename(columns={"failed_count": "rows_quarantined"})
    )

    merged = pd.merge(ingested_daily, quarantined_daily, on="batch_date", how="outer").fillna(0)
    if not merged.empty:
        merged["rows_ingested"] = merged["rows_ingested"].astype(int)
        merged["rows_quarantined"] = merged["rows_quarantined"].astype(int)
        merged = merged.sort_values("batch_date")
    return merged


def render() -> None:
    """Render the Pipeline & Data Quality Health tab."""
    raw_df = read_delta_table("dq/dq_audit_results")
    if raw_df is None:
        st.info("`dq/dq_audit_results` is not built yet.")
        return
    if raw_df.empty:
        st.info("`dq/dq_audit_results` exists but contains no audit records yet.")
        return

    df = _prepare_audit_df(raw_df)
    if filter_by_period is not None:
        df = filter_by_period(df, "batch_date")
        if df.empty:
            st.info("No DQ audit records fall inside the selected sidebar period.")
            return

    st.subheader("Pipeline & Data Quality Health")
    st.caption("Source: `dq/dq_audit_results` (Bronze, Silver, and Gold gates)")

    col_f1, col_f2, col_f3 = st.columns(3)
    layers = sorted(df["layer"].dropna().unique().tolist())
    statuses = [s for s in ("PASS", "WARN", "FAIL") if s in set(df["status"].dropna())]
    tables = sorted(df["table_name"].dropna().unique().tolist())

    with col_f1:
        selected_layers = st.multiselect("Layer", layers, default=layers, key="dq_layer_filter")
    with col_f2:
        selected_statuses = st.multiselect(
            "Status", statuses, default=statuses, key="dq_status_filter"
        )
    with col_f3:
        selected_tables = st.multiselect("Table", tables, default=tables, key="dq_table_filter")

    filtered = df[
        df["layer"].isin(selected_layers)
        & df["status"].isin(selected_statuses)
        & df["table_name"].isin(selected_tables)
    ]

    total_checks = len(filtered)
    pass_count = int((filtered["status"] == "PASS").sum())
    warn_count = int((filtered["status"] == "WARN").sum())
    fail_count = int((filtered["status"] == "FAIL").sum())
    pass_rate = (pass_count / total_checks * 100.0) if total_checks else 0.0

    m1, m2, m3, m4 = st.columns(4)
    m1.metric("Checks Run", f"{total_checks:,}")
    m2.metric("Pass Rate", f"{pass_rate:.1f}%", f"{pass_count:,} PASS")
    m3.metric("Warnings", f"{warn_count:,}")
    m4.metric("Hard Failures", f"{fail_count:,}")

    st.markdown("### Pass / Warn / Fail Run History")
    if filtered.empty:
        st.info("No audit rows match the active filters.")
        return

    history = filtered.pivot_table(
        index="batch_date",
        columns="status",
        values="check_name",
        aggfunc="count",
        fill_value=0,
    ).sort_index()
    for col in ("PASS", "WARN", "FAIL"):
        if col not in history.columns:
            history[col] = 0
    st.bar_chart(history[["PASS", "WARN", "FAIL"]])

    st.markdown("### Daily Rows Ingested vs. Quarantined")
    volume_df = _daily_volume_summary(df)
    if volume_df.empty:
        st.info("Bronze/Silver volume metrics are not available in `dq/dq_audit_results` yet.")
    else:
        st.bar_chart(volume_df.set_index("batch_date")[["rows_ingested", "rows_quarantined"]])
        st.dataframe(volume_df, use_container_width=True, hide_index=True)

    st.markdown("### DQ Failures & Warnings by Rule and Table")
    issues = filtered[filtered["status"].isin(["FAIL", "WARN"])].copy()
    if issues.empty:
        st.success("No FAIL or WARN checks in the selected scope.")
    else:
        breakdown = (
            issues.groupby(
                ["layer", "table_name", "check_name", "severity", "status"], as_index=False
            )
            .agg(
                occurrences=("batch_date", "count"),
                total_failed_rows=("failed_count", "sum"),
                latest_batch_date=("batch_date", "max"),
            )
            .sort_values(
                by=["status", "occurrences", "total_failed_rows"],
                ascending=[True, False, False],
            )
        )
        st.dataframe(breakdown, use_container_width=True, hide_index=True)

        rule_chart = (
            breakdown.assign(rule=breakdown["table_name"] + "::" + breakdown["check_name"])
            .set_index("rule")[["occurrences"]]
            .head(20)
        )
        st.bar_chart(rule_chart)

    st.markdown("### Audit Check History")
    sort_cols = ["batch_date", "checked_at"] if "checked_at" in filtered.columns else ["batch_date"]
    st.dataframe(
        filtered.sort_values(by=sort_cols, ascending=False),
        use_container_width=True,
        hide_index=True,
    )
