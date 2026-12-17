"""Unit tests for `gold_department_finance`."""

from __future__ import annotations

from datetime import date
from pathlib import Path

import pytest
from pyspark.sql import SparkSession

from spark_jobs.gold import build_department_finance as gdf

OPEN_END = date(9999, 12, 31)
BATCH = "2026-02-10"  # February is still in progress: reference day = batch date


@pytest.fixture()
def frames(spark: SparkSession):
    scd2 = spark.createDataFrame(
        [
            # E1 moves from Data to Engineering on 2026-02-05.
            ("E1", "Data", True, date(2026, 1, 1), date(2026, 2, 5)),
            ("E1", "Engineering", True, date(2026, 2, 5), OPEN_END),
            # E2 leaves on 2026-01-10: still a version, but no longer active.
            ("E2", "Data", True, date(2026, 1, 1), date(2026, 1, 10)),
            ("E2", "Data", False, date(2026, 1, 10), OPEN_END),
            ("E3", "Engineering", True, date(2026, 1, 1), OPEN_END),
        ],
        "emp_id string, department string, is_active boolean, valid_from date, valid_to date",
    )
    timesheets = spark.createDataFrame(
        [
            ("E1", date(2026, 1, 5), 8.0),  # Data
            ("E2", date(2026, 1, 6), 4.0),  # Data, before leaving
            ("E1", date(2026, 2, 6), 6.0),  # Engineering, after the move
            ("E3", date(2026, 2, 3), 5.0),  # Engineering
            ("E3", date(2026, 2, 20), 3.0),  # after the batch date
        ],
        "emp_id string, work_date date, hours double",
    )
    expenses = spark.createDataFrame(
        [
            ("X1", "Data", "Travel & Lodging", date(2026, 1, 2), 100.0),
            ("X2", "Data", "Travel & Lodging", date(2026, 1, 9), 50.0),
            ("X3", "Data", "Training", date(2026, 1, 3), 30.0),
            ("X4", "Engineering", "Hardware", date(2026, 2, 2), 20.0),
            ("X5", "Sales", "Travel & Lodging", date(2026, 1, 4), 10.0),  # nobody in Sales
            ("X6", "Data", "Training", date(2026, 3, 2), 99.0),  # after the batch date
        ],
        "exp_id string, department string, category string, expense_date date, amount_eur double",
    )
    return expenses, timesheets, scd2


def _rows(df):
    return {(r["department"], r["category"], r["year_month"]): r for r in df.collect()}


def _in_batch(expenses, timesheets):
    as_of = date.fromisoformat(BATCH)
    return expenses.filter(expenses.expense_date <= as_of), timesheets.filter(
        timesheets.work_date <= as_of
    )


def test_month_calendar_weekdays(spark: SparkSession):
    months = spark.createDataFrame([("2026-01",), ("2026-02",)], "year_month string")
    cal = {r["year_month"]: r for r in gdf.month_calendar(months, BATCH).collect()}
    assert cal["2026-01"]["ref_day"] == date(2026, 1, 31)
    assert cal["2026-01"]["weekdays"] == 22
    assert cal["2026-02"]["ref_day"] == date(2026, 2, 10)  # month in progress
    assert cal["2026-02"]["weekdays"] == 7  # Feb 2-6 and 9-10


def test_expenses_on_full_grain(frames):
    expenses, timesheets, scd2 = frames
    expenses, timesheets = _in_batch(expenses, timesheets)
    rows = _rows(gdf.build(expenses, timesheets, scd2, BATCH))
    assert set(rows) == {
        ("Data", "Travel & Lodging", "2026-01"),
        ("Data", "Training", "2026-01"),
        ("Engineering", "Hardware", "2026-02"),
        ("Sales", "Travel & Lodging", "2026-01"),
    }
    travel = rows[("Data", "Travel & Lodging", "2026-01")]
    assert travel["total_expense_eur"] == 150.0
    assert travel["expense_count"] == 2


def test_point_in_time_headcount_and_utilization(frames):
    expenses, timesheets, scd2 = frames
    expenses, timesheets = _in_batch(expenses, timesheets)
    rows = _rows(gdf.build(expenses, timesheets, scd2, BATCH))

    # Data, January: E1 on Jan 31 (E2 has left); hours of E1 (8) and E2 before leaving (4).
    for category in ("Travel & Lodging", "Training"):  # repeated on every category row
        data_jan = rows[("Data", category, "2026-01")]
        assert data_jan["headcount"] == 1
        assert data_jan["billable_hours"] == 12.0
        assert data_jan["available_hours"] == 1 * 8 * 22
        assert data_jan["billable_utilization_pct"] == pytest.approx(6.82)

    # Engineering, February: E1 moved in on Feb 5, so E1 + E3 on the reference day Feb 10.
    eng_feb = rows[("Engineering", "Hardware", "2026-02")]
    assert eng_feb["headcount"] == 2
    assert eng_feb["billable_hours"] == 11.0  # E1 6 + E3 5; the Feb 20 timesheet is excluded
    assert eng_feb["available_hours"] == 2 * 8 * 7
    assert eng_feb["billable_utilization_pct"] == pytest.approx(9.82)

    # Sales has expenses but no employees: no division by zero.
    sales = rows[("Sales", "Travel & Lodging", "2026-01")]
    assert sales["headcount"] == 0
    assert sales["billable_hours"] == 0.0
    assert sales["available_hours"] == 0.0
    assert sales["billable_utilization_pct"] is None


def test_run_is_idempotent_and_respects_as_of_date(spark, frames, tmp_path: Path):
    expenses, timesheets, scd2 = frames
    lake = str(tmp_path)
    for name, df in {
        "silver_expenses": expenses,
        "silver_timesheets": timesheets,
        "silver_employees_scd2": scd2,
    }.items():
        df.write.format("delta").save(f"{lake}/silver/{name}")

    gdf.run(spark, BATCH, lake, run_id="r1")
    gdf.run(spark, BATCH, lake, run_id="r2")
    out = spark.read.format("delta").load(f"{lake}/gold/{gdf.TABLE_NAME}")
    assert out.count() == 4  # March expense is after the as-of date
    assert {r["_run_id"] for r in out.collect()} == {"r2"}
    assert out.groupBy(*gdf.GRAIN).count().filter("count > 1").count() == 0
    assert list(out.columns) == [*gdf.OUTPUT_COLUMNS, "_as_of_date", "_run_id", "_gold_updated_at"]
    eng = out.filter("department = 'Engineering'").collect()[0]
    assert eng["billable_hours"] == 11.0
