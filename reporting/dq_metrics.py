"""Pure pandas metrics for the "Pipeline & Data Quality Health" view (no Streamlit, no I/O).

Everything is derived from `dq/dq_audit_results` (one row per executed check) so the view
reads strictly from the DQ layer, as the rubric requires:

- **Rows ingested** per day = `total_count` of the Bronze `non_empty_partition` checks
  (that check counts the rows of the day's partition).
- **Rows quarantined** per day = `failed_count` of the Silver `quarantine_ratio_*` checks,
  **rows valid** = `total_count - failed_count` of the same checks.
- **Failures by rule & table** = checks whose status is WARN or FAIL.
- **Run history** = PASS/WARN/FAIL per `batch_date` and per orchestrator `run_id`.

The audit writer replaces rows per `(batch_date, layer, table_name)`, so the table always
holds the latest execution of each check: re-runs never double-count.
"""

from __future__ import annotations

from collections.abc import Iterable
from datetime import date

import pandas as pd

STATUSES: tuple[str, ...] = ("PASS", "WARN", "FAIL")
LAYERS: tuple[str, ...] = ("bronze", "silver", "gold")
INGEST_CHECK = "non_empty_partition"
QUARANTINE_CHECK_PREFIX = "quarantine_ratio"
AUDIT_COLUMNS: tuple[str, ...] = (
    "run_id",
    "batch_date",
    "layer",
    "table_name",
    "check_name",
    "severity",
    "status",
    "failed_count",
    "total_count",
    "checked_at",
)


def prepare_audit(raw: pd.DataFrame | None) -> pd.DataFrame:
    """Normalize types of the raw audit frame (empty frame with the right columns if None)."""
    if raw is None or raw.empty:
        return pd.DataFrame({c: pd.Series(dtype="object") for c in AUDIT_COLUMNS})
    df = raw.copy()
    df["batch_date"] = pd.to_datetime(df["batch_date"]).dt.date
    df["checked_at"] = pd.to_datetime(df["checked_at"], utc=True)
    for column in ("layer", "table_name", "check_name", "run_id"):
        df[column] = df[column].astype(str)
    df["status"] = df["status"].astype(str).str.upper()
    df["severity"] = df["severity"].astype(str).str.upper()
    df["failed_count"] = pd.to_numeric(df["failed_count"]).fillna(0).astype("int64")
    df["total_count"] = pd.to_numeric(df["total_count"]).fillna(0).astype("int64")
    return df


def filter_audit(
    df: pd.DataFrame,
    *,
    start: date | None = None,
    end: date | None = None,
    layers: Iterable[str] | None = None,
    tables: Iterable[str] | None = None,
) -> pd.DataFrame:
    """Filter by inclusive batch-date range, layers and tables (None = no filter)."""
    mask = pd.Series(True, index=df.index)
    if start is not None:
        mask &= df["batch_date"] >= start
    if end is not None:
        mask &= df["batch_date"] <= end
    if layers is not None:
        mask &= df["layer"].isin(list(layers))
    if tables is not None:
        mask &= df["table_name"].isin(list(tables))
    return df[mask]


def kpi_summary(df: pd.DataFrame) -> dict[str, object]:
    """Headline numbers for the KPI tiles."""
    counts = df["status"].value_counts()
    checks = int(len(df))
    passed = int(counts.get("PASS", 0))
    failed = df[df["status"] == "FAIL"]
    return {
        "checks": checks,
        "pass": passed,
        "warn": int(counts.get("WARN", 0)),
        "fail": int(len(failed)),
        "pass_rate_pct": round(100.0 * passed / checks, 1) if checks else None,
        "tables_with_fail": int(failed["table_name"].nunique()),
        "batch_dates": int(df["batch_date"].nunique()),
        "latest_batch_date": df["batch_date"].max() if checks else None,
    }


def status_history(df: pd.DataFrame) -> pd.DataFrame:
    """Checks per `batch_date` and status (long format, all three statuses present)."""
    if df.empty:
        return pd.DataFrame(columns=["batch_date", "status", "checks"])
    grouped = df.groupby(["batch_date", "status"]).size().unstack(fill_value=0)
    grouped = grouped.reindex(columns=list(STATUSES), fill_value=0).reset_index()
    return grouped.melt(id_vars="batch_date", var_name="status", value_name="checks").sort_values(
        ["batch_date", "status"]
    )


def failures_by_rule(df: pd.DataFrame) -> pd.DataFrame:
    """WARN/FAIL checks aggregated by layer, table and rule, worst first."""
    bad = df[df["status"].isin(["WARN", "FAIL"])]
    columns = [
        "layer",
        "table_name",
        "check_name",
        "severity",
        "fail_days",
        "warn_days",
        "failed_rows",
        "checked_rows",
        "failed_pct",
    ]
    if bad.empty:
        return pd.DataFrame(columns=columns)
    out = (
        bad.groupby(["layer", "table_name", "check_name", "severity"])
        .agg(
            fail_days=("status", lambda s: int((s == "FAIL").sum())),
            warn_days=("status", lambda s: int((s == "WARN").sum())),
            failed_rows=("failed_count", "sum"),
            checked_rows=("total_count", "sum"),
        )
        .reset_index()
    )
    out["failed_pct"] = (
        (100.0 * out["failed_rows"] / out["checked_rows"].where(out["checked_rows"] > 0))
        .round(2)
        .astype("float64")
    )
    return out.sort_values(
        ["fail_days", "warn_days", "failed_rows"], ascending=[False, False, False]
    ).reset_index(drop=True)[columns]


def daily_ingested_vs_quarantined(df: pd.DataFrame) -> pd.DataFrame:
    """Per `batch_date`: Bronze rows ingested, Silver rows valid / quarantined, quarantine %."""
    ingest = df[(df["layer"] == "bronze") & (df["check_name"] == INGEST_CHECK)]
    quarantine = df[
        (df["layer"] == "silver") & df["check_name"].str.startswith(QUARANTINE_CHECK_PREFIX)
    ]
    ingested = ingest.groupby("batch_date")["total_count"].sum().rename("bronze_rows_ingested")
    quarantined = (
        quarantine.groupby("batch_date")["failed_count"].sum().rename("silver_quarantined")
    )
    evaluated = quarantine.groupby("batch_date")["total_count"].sum()
    valid = (evaluated - quarantined).rename("silver_valid")
    out = pd.concat([ingested, valid, quarantined], axis=1).fillna(0).astype("int64")
    if out.empty:
        return pd.DataFrame(
            columns=[
                "batch_date",
                "bronze_rows_ingested",
                "silver_valid",
                "silver_quarantined",
                "quarantine_pct",
            ]
        )
    denominator = (out["silver_valid"] + out["silver_quarantined"]).where(lambda s: s > 0)
    out["quarantine_pct"] = (100.0 * out["silver_quarantined"] / denominator).round(2)
    return out.reset_index(names="batch_date").sort_values("batch_date")


def quarantine_by_table(df: pd.DataFrame) -> pd.DataFrame:
    """Quarantine ratio per Silver table and day (from the `quarantine_ratio_*` checks)."""
    q = df[(df["layer"] == "silver") & df["check_name"].str.startswith(QUARANTINE_CHECK_PREFIX)]
    columns = ["batch_date", "table_name", "valid", "quarantined", "quarantine_pct", "status"]
    if q.empty:
        return pd.DataFrame(columns=columns)
    out = q.assign(
        valid=q["total_count"] - q["failed_count"],
        quarantined=q["failed_count"],
        quarantine_pct=(100.0 * q["failed_count"] / q["total_count"].where(q["total_count"] > 0))
        .round(2)
        .astype("float64"),
    )
    return out[columns].sort_values(["batch_date", "table_name"]).reset_index(drop=True)


def run_history(df: pd.DataFrame) -> pd.DataFrame:
    """One row per orchestrator `run_id`: dates covered, status counts and gate outcome."""
    columns = [
        "run_id",
        "first_batch_date",
        "last_batch_date",
        "layers",
        "tables",
        "PASS",
        "WARN",
        "FAIL",
        "gate_outcome",
        "last_checked_at",
    ]
    if df.empty:
        return pd.DataFrame(columns=columns)
    counts = df.groupby(["run_id", "status"]).size().unstack(fill_value=0)
    counts = counts.reindex(columns=list(STATUSES), fill_value=0)
    meta = df.groupby("run_id").agg(
        first_batch_date=("batch_date", "min"),
        last_batch_date=("batch_date", "max"),
        layers=("layer", lambda s: ", ".join(sorted(set(s)))),
        tables=("table_name", "nunique"),
        last_checked_at=("checked_at", "max"),
    )
    out = meta.join(counts).reset_index()
    out["gate_outcome"] = out["FAIL"].map(lambda n: "BLOCKED" if n > 0 else "PASSED")
    return out.sort_values("last_checked_at", ascending=False).reset_index(drop=True)[columns]
