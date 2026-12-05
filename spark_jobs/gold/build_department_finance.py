"""Gold mart `gold_department_finance`: expenses, headcount and billable utilization.

Grain `(department, category, year_month)` (`docs/STUDENT_ASSIGNMENT.md` §4.2; B5 of the
work split).

Inputs (Silver, all `_batch_date <= batch_date`):
- `silver_expenses`: `department, category, amount_eur, expense_date` (valid, deduplicated rows);
- `silver_employees_scd2`: closed intervals `[valid_from, valid_to]`, `department`, `is_active`,
  `hire_date`, `termination_date`;
- `silver_timesheets`: valid rows `emp_id, work_date, hours`.

Metric definitions (also in `docs/architecture.md`):
- `total_expense_eur` = sum of `amount_eur` and `expense_count` = number of expenses, both per
  `(department, category, year_month(expense_date))`.
- The month is cut at `batch_date`: `period_end = least(last day of month, batch_date)`, so a
  running month is measured only up to the processed day.
- `headcount` = distinct employees who were **active in the department on at least one day of
  the month** (point-in-time from SCD2). An employee is active on day d when:
  - the version valid on d has `is_active = true`;
  - `hire_date <= d`;
  - `d < termination_date` (same rule as the zombie timesheet check
    `work_date >= termination_date`).

  An employee who changes department during the month counts in both departments.
- `billable_hours` = sum of valid timesheet `hours` in the month, assigned to the department of
  the SCD2 version valid on `work_date` (point-in-time). Every valid timesheet row has a
  `project_id`, so all valid hours are billable.
- `available_hours` = `headcount x business days (Mon-Fri, start of month .. period_end) x 8`.
  Public holidays are ignored.
- `billable_utilization_pct` = `billable_hours / available_hours x 100`, NULL if
  `available_hours = 0`.
- Headcount, hours and utilization are department-month values. They repeat on every category
  row of that department and month, so they must not be summed across categories.

Idempotent: the mart is rebuilt from Silver on every run and overwritten.
"""

from __future__ import annotations

import argparse
import uuid
from datetime import date

from delta.tables import DeltaTable
from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T

from dq.checks import (
    check_reconciliation,
    check_row_condition,
    check_unique_key,
    check_value_range,
)
from dq.framework import check_not_null, enforce_dq_gate, write_audit_results
from spark_jobs.common.spark_session import get_lakehouse_root, get_spark_session, join_path

TABLE_NAME = "gold_department_finance"
HOURS_PER_BUSINESS_DAY = 8.0
OPEN_END = date(9999, 12, 31)
GRAIN = ("department", "category", "year_month")
OUTPUT_COLUMNS = (
    "department",
    "category",
    "year_month",
    "total_expense_eur",
    "expense_count",
    "headcount",
    "billable_hours",
    "available_hours",
    "billable_utilization_pct",
    "business_days",
    "period_start",
    "period_end",
)

EMPTY_INPUT_SCHEMAS: dict[str, T.StructType] = {
    "silver_expenses": T.StructType(
        [
            T.StructField("department", T.StringType()),
            T.StructField("category", T.StringType()),
            T.StructField("amount_eur", T.DoubleType()),
            T.StructField("expense_date", T.DateType()),
        ]
    ),
    "silver_employees_scd2": T.StructType(
        [
            T.StructField("emp_id", T.StringType()),
            T.StructField("department", T.StringType()),
            T.StructField("is_active", T.BooleanType()),
            T.StructField("hire_date", T.DateType()),
            T.StructField("termination_date", T.DateType()),
            T.StructField("valid_from", T.DateType()),
            T.StructField("valid_to", T.DateType()),
        ]
    ),
    "silver_timesheets": T.StructType(
        [
            T.StructField("emp_id", T.StringType()),
            T.StructField("work_date", T.DateType()),
            T.StructField("hours", T.DoubleType()),
        ]
    ),
}


def _year_month(column: str) -> Column:
    return F.date_format(F.col(column), "yyyy-MM")


def expense_totals(expenses: DataFrame) -> DataFrame:
    """`(department, category, year_month, total_expense_eur, expense_count)`."""
    return (
        expenses.withColumn("year_month", _year_month("expense_date"))
        .groupBy(*GRAIN)
        .agg(
            F.round(F.sum("amount_eur"), 2).alias("total_expense_eur"),
            F.count(F.lit(1)).cast("long").alias("expense_count"),
        )
    )


def month_periods(year_months: DataFrame, batch_date: str) -> DataFrame:
    """`(year_month, period_start, period_end, business_days)`; months are cut at `batch_date`."""
    start = F.to_date(F.concat(F.col("year_month"), F.lit("-01")))
    periods = (
        year_months.select("year_month")
        .distinct()
        .withColumn("period_start", start)
        .withColumn("period_end", F.least(F.last_day(start), F.to_date(F.lit(batch_date))))
    )
    days = F.when(
        F.col("period_start") <= F.col("period_end"),
        F.sequence(F.col("period_start"), F.col("period_end")),
    ).otherwise(F.array().cast("array<date>"))
    # dayofweek: 1 = Sunday, 7 = Saturday
    weekdays = F.filter(days, lambda d: ~F.dayofweek(d).isin(1, 7))
    return periods.withColumn("business_days", F.size(weekdays).cast("long"))


def department_headcount(employees_scd2: DataFrame, periods: DataFrame) -> DataFrame:
    """`(department, year_month, headcount)`: employees active in the department in the month."""
    versions = employees_scd2.filter(F.col("is_active") & F.col("department").isNotNull())
    last_active_day = F.coalesce(F.date_sub(F.col("termination_date"), 1), F.lit(OPEN_END))
    first_day = F.greatest(
        F.col("valid_from"),
        F.col("period_start"),
        F.coalesce(F.col("hire_date"), F.col("valid_from")),
    )
    last_day = F.least(F.col("valid_to"), F.col("period_end"), last_active_day)
    return (
        versions.crossJoin(F.broadcast(periods.select("year_month", "period_start", "period_end")))
        .filter(first_day <= last_day)
        .groupBy("department", "year_month")
        .agg(F.countDistinct("emp_id").cast("long").alias("headcount"))
    )


def department_billable_hours(timesheets: DataFrame, employees_scd2: DataFrame) -> DataFrame:
    """`(department, year_month, billable_hours)` with the department valid on `work_date`."""
    t = timesheets.select("emp_id", "work_date", "hours").alias("t")
    e = employees_scd2.select("emp_id", "department", "valid_from", "valid_to").alias("e")
    joined = t.join(
        e,
        (F.col("t.emp_id") == F.col("e.emp_id"))
        & F.col("t.work_date").between(F.col("e.valid_from"), F.col("e.valid_to")),
        "inner",
    )
    return (
        joined.select(
            F.col("e.department").alias("department"),
            _year_month("t.work_date").alias("year_month"),
            F.col("t.hours").alias("hours"),
        )
        .groupBy("department", "year_month")
        .agg(F.sum("hours").alias("billable_hours"))
    )


def build_department_finance(
    expenses: DataFrame,
    employees_scd2: DataFrame,
    timesheets: DataFrame,
    batch_date: str,
) -> DataFrame:
    """Pure DataFrame logic of the mart (unit-testable without Delta)."""
    cut = F.to_date(F.lit(batch_date))
    totals = expense_totals(expenses)
    periods = month_periods(totals, batch_date)
    headcount = department_headcount(employees_scd2, periods)
    hours = department_billable_hours(timesheets.filter(F.col("work_date") <= cut), employees_scd2)

    available = F.col("headcount") * F.col("business_days") * F.lit(HOURS_PER_BUSINESS_DAY)
    mart = (
        totals.join(periods, "year_month", "left")
        .join(headcount, ["department", "year_month"], "left")
        .join(hours, ["department", "year_month"], "left")
        .withColumn("headcount", F.coalesce(F.col("headcount"), F.lit(0)).cast("long"))
        .withColumn("billable_hours", F.round(F.coalesce(F.col("billable_hours"), F.lit(0.0)), 2))
        .withColumn("available_hours", available.cast("double"))
        .withColumn(
            "billable_utilization_pct",
            F.when(
                F.col("available_hours") > 0,
                F.round(F.col("billable_hours") / F.col("available_hours") * 100, 2),
            ),
        )
    )
    return mart.select(*OUTPUT_COLUMNS)


def _read_silver(spark: SparkSession, root: str, table: str, batch_date: str) -> DataFrame:
    path = join_path(root, "silver", table)
    if not DeltaTable.isDeltaTable(spark, path):
        return spark.createDataFrame([], EMPTY_INPUT_SCHEMAS[table])
    df = spark.read.format("delta").load(path)
    if "_batch_date" in df.columns and table != "silver_employees_scd2":
        df = df.filter(F.col("_batch_date") <= F.to_date(F.lit(batch_date)))
    return df


def run(
    spark: SparkSession,
    batch_date: str,
    lakehouse_root: str | None = None,
    run_id: str | None = None,
) -> dict[str, int]:
    """Rebuild `gold/gold_department_finance` as of `batch_date` + Gold DQ."""
    root = get_lakehouse_root(lakehouse_root)
    run_id = run_id or f"manual-{batch_date}-{uuid.uuid4().hex[:8]}"

    expenses = _read_silver(spark, root, "silver_expenses", batch_date).cache()
    employees = _read_silver(spark, root, "silver_employees_scd2", batch_date)
    timesheets = _read_silver(spark, root, "silver_timesheets", batch_date)
    source_expenses = expenses.count()

    mart = build_department_finance(expenses, employees, timesheets, batch_date).withColumn(
        "_gold_updated_at", F.current_timestamp()
    )
    target = join_path(root, "gold", TABLE_NAME)
    mart.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(target)

    stored = spark.read.format("delta").load(target).cache()
    stored_expenses = int(stored.agg(F.coalesce(F.sum("expense_count"), F.lit(0))).first()[0])
    ctx = {"run_id": run_id, "batch_date": batch_date, "layer": "gold", "table_name": TABLE_NAME}
    results = [
        # hard
        check_not_null(stored, "year_month", **ctx),
        check_unique_key(stored, list(GRAIN), **ctx),
        # every Silver expense lands in exactly one mart row (no silent loss in the aggregation)
        check_reconciliation(source_expenses, stored_expenses, 0, **ctx),
        # soft
        check_not_null(stored, "department", severity="WARN", **ctx),
        check_not_null(stored, "category", severity="WARN", **ctx),
        check_row_condition(
            stored, "headcount = 0", check_name="department_without_headcount", **ctx
        ),
        check_value_range(
            stored,
            "billable_utilization_pct",
            min_value=0.0,
            max_value=100.0,
            severity="WARN",
            **ctx,
        ),
    ]
    write_audit_results(spark, results, join_path(root, "dq", "dq_audit_results"))

    counts = {
        "rows": stored.count(),
        "expenses": source_expenses,
        "departments": stored.select("department").distinct().count(),
        "months": stored.select("year_month").distinct().count(),
    }
    expenses.unpersist()
    stored.unpersist()
    enforce_dq_gate(results)
    return counts


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Build gold_department_finance.")
    parser.add_argument("--batch-date", required=True, help="Logical batch date (YYYY-MM-DD).")
    parser.add_argument("--lakehouse-root", default=None, help="Override Lakehouse root path.")
    parser.add_argument("--run-id", default=None, help="Orchestrator run identifier.")
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    spark = get_spark_session("gold-department-finance")
    try:
        counts = run(spark, args.batch_date, args.lakehouse_root, args.run_id)
        summary = ", ".join(f"{k}={v}" for k, v in counts.items())
        print(f"[gold] {TABLE_NAME} batch_date={args.batch_date}: {summary}")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
