"""Unit tests for the DQ Health dashboard metrics (`reporting/dq_metrics.py`).

Pure pandas: no Spark, no Delta. The Spark container does not mount `reporting/`, so the
module is skipped there; it runs in CI (`uv run pytest`) and locally with `uv run pytest`.
"""

from __future__ import annotations

from datetime import date, datetime, timezone

import pytest

pd = pytest.importorskip("pandas")
m = pytest.importorskip("reporting.dq_metrics")

D1, D2, D3 = date(2026, 1, 2), date(2026, 1, 3), date(2026, 1, 5)
T0 = datetime(2026, 12, 3, 14, 0, tzinfo=timezone.utc)


def _row(run, day, layer, table, check, status, failed, total, severity="ERROR", minute=0):
    return {
        "run_id": run,
        "batch_date": day,
        "layer": layer,
        "table_name": table,
        "check_name": check,
        "severity": severity,
        "status": status,
        "failed_count": failed,
        "total_count": total,
        "checked_at": T0.replace(minute=minute),
    }


@pytest.fixture()
def audit():
    rows = [
        # Bronze ingestion (rows of the day's partition) + soft duplicate WARN
        _row("r1", D1, "bronze", "timesheets", "non_empty_partition", "PASS", 0, 3620),
        _row("r1", D1, "bronze", "employees", "non_empty_partition", "PASS", 0, 1200),
        _row("r1", D1, "bronze", "timesheets", "duplicate_rate_ts_id", "WARN", 366, 3620, "WARN"),
        # weekend fx: empty partition allowed -> PASS with 0 rows
        _row("r2", D2, "bronze", "fx_rates", "non_empty_partition", "PASS", 0, 0),
        # Silver quarantine ratio: 2,000 valid + 500 quarantined -> 20 % -> WARN
        _row("r1", D1, "silver", "silver_timesheets", "quarantine_ratio_le_8pct", "WARN", 500,
             2500, "WARN", 5),
        _row("r1", D1, "silver", "silver_timesheets", "reconciliation_no_silent_loss", "PASS",
             0, 3620, minute=5),
        # a hard failure on a later day blocks the run
        _row("r3", D3, "bronze", "fx_rates", "non_empty_partition", "FAIL", 1, 0, minute=9),
    ]  # fmt: skip
    raw = pd.DataFrame(rows)
    raw["status"] = raw["status"].str.lower()  # prepare_audit must normalise case
    return m.prepare_audit(raw)


def test_prepare_audit_handles_missing_table():
    empty = m.prepare_audit(None)
    assert empty.empty
    assert list(empty.columns) == list(m.AUDIT_COLUMNS)
    assert m.kpi_summary(empty)["pass_rate_pct"] is None


def test_kpis_and_filters(audit):
    k = m.kpi_summary(audit)
    assert (k["checks"], k["pass"], k["warn"], k["fail"]) == (7, 4, 2, 1)
    assert k["pass_rate_pct"] == pytest.approx(57.1)
    assert k["tables_with_fail"] == 1
    assert k["latest_batch_date"] == D3

    only_d1_silver = m.filter_audit(audit, start=D1, end=D1, layers=["silver"])
    assert set(only_d1_silver["table_name"]) == {"silver_timesheets"}
    assert len(m.filter_audit(audit, tables=["fx_rates"])) == 2


def test_daily_ingested_vs_quarantined(audit):
    daily = m.daily_ingested_vs_quarantined(audit).set_index("batch_date")
    assert daily.loc[D1, "bronze_rows_ingested"] == 4820  # 3,620 + 1,200
    assert daily.loc[D1, "silver_valid"] == 2000
    assert daily.loc[D1, "silver_quarantined"] == 500
    assert daily.loc[D1, "quarantine_pct"] == pytest.approx(20.0)
    assert daily.loc[D2, "bronze_rows_ingested"] == 0  # weekend fx counted, no crash
    assert pd.isna(daily.loc[D2, "quarantine_pct"])  # no Silver data -> no ratio


def test_quarantine_by_table(audit):
    q = m.quarantine_by_table(audit)
    assert q.to_dict("records")[0] == {
        "batch_date": D1,
        "table_name": "silver_timesheets",
        "valid": 2000,
        "quarantined": 500,
        "quarantine_pct": 20.0,
        "status": "WARN",
    }


def test_status_history_has_all_statuses_per_day(audit):
    hist = m.status_history(audit)
    assert len(hist) == 3 * 3  # 3 batch dates x PASS/WARN/FAIL
    d3 = hist[hist["batch_date"] == D3].set_index("status")["checks"].to_dict()
    assert d3 == {"PASS": 0, "WARN": 0, "FAIL": 1}


def test_failures_by_rule_orders_hard_failures_first(audit):
    fails = m.failures_by_rule(audit)
    assert list(fails["check_name"])[0] == "non_empty_partition"  # the FAIL comes first
    assert len(fails) == 3
    dup = fails[fails["check_name"] == "duplicate_rate_ts_id"].iloc[0]
    assert (dup["warn_days"], dup["failed_rows"]) == (1, 366)
    assert dup["failed_pct"] == pytest.approx(10.11)
    fx = fails[fails["table_name"] == "fx_rates"].iloc[0]
    assert pd.isna(fx["failed_pct"])  # total 0 -> no division by zero


def test_run_history_gate_outcome(audit):
    runs = m.run_history(audit).set_index("run_id")
    assert runs.loc["r3", "gate_outcome"] == "BLOCKED"
    assert runs.loc["r1", "gate_outcome"] == "PASSED"
    assert (runs.loc["r1", "PASS"], runs.loc["r1", "WARN"]) == (3, 2)
    assert runs.loc["r1", "layers"] == "bronze, silver"
    assert list(runs.index)[0] == "r3"  # newest run first
