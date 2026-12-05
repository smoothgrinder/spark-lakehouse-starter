"""Tests for the Gold mart `gold_department_finance` (B5)."""

from __future__ import annotations

from datetime import date
from pathlib import Path

from pyspark.sql import SparkSession

from spark_jobs.common.spark_session import join_path
from spark_jobs.gold.build_department_finance import (
    OUTPUT_COLUMNS,
    build_department_finance,
    run,
)

BATCH = "2026-03-10"
OPEN = date(9999, 12, 31)


def _expenses(spark: SparkSession):
    return spark.createDataFrame(
        [
            ("X1", "Sales", "Travel & Lodging", 100.0, date(2026, 1, 3), date(2026, 1, 3)),
            ("X2", "Sales", "Travel & Lodging", 50.5, date(2026, 1, 20), date(2026, 1, 20)),
            ("X3", "Sales", "Training", 30.0, date(2026, 1, 10), date(2026, 1, 10)),
            ("X4", "Data", "Hardware", 200.0, date(2026, 1, 25), date(2026, 1, 26)),
            ("X5", "Sales", "Travel & Lodging", 10.0, date(2026, 2, 3), date(2026, 2, 3)),
            ("X6", "Sales", "Hardware", 5.0, date(2026, 3, 10), date(2026, 3, 10)),
            # department without any employee -> headcount 0, utilization NULL, WARN
            ("X7", "Marketing", "Travel & Lodging", 7.0, date(2026, 1, 5), date(2026, 1, 5)),
            # delivered after the batch date -> not part of the 2026-03-10 mart
            ("X8", "Sales", "Hardware", 999.0, date(2026, 3, 11), date(2026, 3, 11)),
        ],
        "exp_id string, department string, category string, amount_eur double, "
        "expense_date date, _batch_date date",
    )


def _employees(spark: SparkSession):
    hired = date(2020, 1, 1)
    return spark.createDataFrame(
        [
            # E1 moves from Sales to Data on 2026-01-16
            ("E1", "Sales", True, hired, None, date(2026, 1, 1), date(2026, 1, 15), False),
            ("E1", "Data", True, hired, None, date(2026, 1, 16), OPEN, True),
            # E2 leaves on 2026-02-10 (last working day 2026-02-09)
            ("E2", "Sales", True, hired, date(2026, 2, 10), date(2026, 1, 1), date(2026, 2, 9),
             False),
            ("E2", "Sales", False, hired, date(2026, 2, 10), date(2026, 2, 10), OPEN, True),
            # E3 joins on 2026-03-05
            ("E3", "Sales", True, date(2026, 3, 5), None, date(2026, 3, 5), OPEN, True),
        ],
        "emp_id string, department string, is_active boolean, hire_date date, "
        "termination_date date, valid_from date, valid_to date, is_current boolean",
    )  # fmt: skip


def _timesheets(spark: SparkSession):
    return spark.createDataFrame(
        [
            ("T1", "E1", date(2026, 1, 5), 8.0, date(2026, 1, 5)),  # Sales (point-in-time)
            ("T2", "E1", date(2026, 1, 20), 6.0, date(2026, 1, 20)),  # Data
            ("T3", "E2", date(2026, 1, 6), 7.5, date(2026, 1, 6)),
            ("T4", "E2", date(2026, 2, 2), 4.0, date(2026, 2, 2)),
            ("T5", "E3", date(2026, 3, 9), 8.0, date(2026, 3, 9)),
            ("T6", "E3", date(2026, 3, 11), 8.0, date(2026, 3, 11)),  # after the batch date
        ],
        "ts_id string, emp_id string, work_date date, hours double, _batch_date date",
    )


def _mart(spark: SparkSession) -> dict[tuple[str, str, str], dict]:
    expenses = _expenses(spark).filter(f"_batch_date <= DATE '{BATCH}'")
    timesheets = _timesheets(spark).filter(f"_batch_date <= DATE '{BATCH}'")
    df = build_department_finance(expenses, _employees(spark), timesheets, BATCH)
    assert tuple(df.columns) == OUTPUT_COLUMNS
    return {(r["department"], r["category"], r["year_month"]): r.asDict() for r in df.collect()}


def test_expense_totals_per_department_category_month(spark):
    m = _mart(spark)
    assert set(m) == {
        ("Sales", "Travel & Lodging", "2026-01"),
        ("Sales", "Training", "2026-01"),
        ("Data", "Hardware", "2026-01"),
        ("Sales", "Travel & Lodging", "2026-02"),
        ("Sales", "Hardware", "2026-03"),
        ("Marketing", "Travel & Lodging", "2026-01"),
    }
    travel_jan = m[("Sales", "Travel & Lodging", "2026-01")]
    assert (travel_jan["total_expense_eur"], travel_jan["expense_count"]) == (150.5, 2)
    assert m[("Sales", "Hardware", "2026-03")]["total_expense_eur"] == 5.0  # X8 excluded


def test_business_days_and_month_cut_at_batch_date(spark):
    m = _mart(spark)
    assert m[("Sales", "Training", "2026-01")]["business_days"] == 22
    assert m[("Sales", "Travel & Lodging", "2026-02")]["business_days"] == 20
    march = m[("Sales", "Hardware", "2026-03")]
    assert (march["period_start"], march["period_end"]) == (date(2026, 3, 1), date(2026, 3, 10))
    assert march["business_days"] == 7  # 2-6 and 9-10 March


def test_point_in_time_headcount_hours_and_utilization(spark):
    m = _mart(spark)
    sales_jan = m[("Sales", "Training", "2026-01")]
    # E1 (Sales until 15 Jan) + E2 = 2; hours: E1 8 h in Sales + E2 7.5 h
    assert (sales_jan["headcount"], sales_jan["billable_hours"]) == (2, 15.5)
    assert sales_jan["available_hours"] == 2 * 22 * 8.0
    assert sales_jan["billable_utilization_pct"] == 4.4
    # department-month metrics repeat on every category row of the same department and month
    assert m[("Sales", "Travel & Lodging", "2026-01")]["headcount"] == 2

    data_jan = m[("Data", "Hardware", "2026-01")]
    assert (data_jan["headcount"], data_jan["billable_hours"]) == (1, 6.0)
    assert data_jan["billable_utilization_pct"] == 3.41

    sales_feb = m[("Sales", "Travel & Lodging", "2026-02")]  # E2 active until 9 Feb
    assert (sales_feb["headcount"], sales_feb["billable_utilization_pct"]) == (1, 2.5)

    sales_mar = m[("Sales", "Hardware", "2026-03")]  # E3 joined, E2 gone, T6 after the cut
    assert (sales_mar["headcount"], sales_mar["billable_hours"]) == (1, 8.0)
    assert sales_mar["billable_utilization_pct"] == 14.29


def test_department_without_employees_has_null_utilization(spark):
    marketing = _mart(spark)[("Marketing", "Travel & Lodging", "2026-01")]
    assert (marketing["headcount"], marketing["available_hours"]) == (0, 0.0)
    assert marketing["billable_utilization_pct"] is None


def test_run_writes_mart_and_gold_audit_idempotently(spark, tmp_path: Path):
    root = str(tmp_path / "lakehouse")
    for name, df in (
        ("silver_expenses", _expenses(spark)),
        ("silver_employees_scd2", _employees(spark)),
        ("silver_timesheets", _timesheets(spark)),
    ):
        df.write.format("delta").mode("overwrite").save(join_path(root, "silver", name))

    first = run(spark, BATCH, lakehouse_root=root, run_id="r1")
    second = run(spark, BATCH, lakehouse_root=root, run_id="r2")
    assert first == second == {"rows": 6, "expenses": 7, "departments": 3, "months": 3}

    mart = spark.read.format("delta").load(join_path(root, "gold", "gold_department_finance"))
    assert mart.count() == 6
    audit = spark.read.format("delta").load(join_path(root, "dq", "dq_audit_results"))
    gold = audit.filter("layer = 'gold' AND table_name = 'gold_department_finance'")
    assert gold.filter("run_id <> 'r2'").count() == 0  # re-run replaced the audit rows
    statuses = {r["check_name"]: r["status"] for r in gold.collect()}
    assert statuses["reconciliation_no_silent_loss"] == "PASS"
    assert statuses["unique_department_category_year_month"] == "PASS"
    assert statuses["department_without_headcount"] == "WARN"  # Marketing
    assert "FAIL" not in statuses.values()


def test_run_on_lakehouse_without_silver_tables_builds_empty_mart(spark, tmp_path: Path):
    root = str(tmp_path / "lakehouse")
    counts = run(spark, "2026-01-02", lakehouse_root=root, run_id="r0")
    assert counts == {"rows": 0, "expenses": 0, "departments": 0, "months": 0}
    mart = spark.read.format("delta").load(join_path(root, "gold", "gold_department_finance"))
    assert mart.count() == 0 and set(OUTPUT_COLUMNS) <= set(mart.columns)
    audit = spark.read.format("delta").load(join_path(root, "dq", "dq_audit_results"))
    assert {r["status"] for r in audit.filter("layer = 'gold'").collect()} == {"PASS"}
