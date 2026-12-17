"""Gold mart: `gold/gold_department_finance`, grain `(department, category, year_month)`.

Inputs (Silver): `silver_expenses`, `silver_timesheets`, `silver_employees_scd2`.

Metrics (definitions: `docs/GOLD_HANDOFF.md`, `docs/SANITY_CHECKS.md` §2):
- `total_expense_eur` = round(sum(`amount_eur`), 2) and `expense_count` = count(*) of valid
  expenses (Silver is already deduplicated and converted to EUR), by `expense_date` month.
- Department-month values, repeated on every category row of that department and month
  (the dashboard takes them once per department-month, never sums them over categories):
  - `headcount`: distinct `emp_id` whose SCD2 version valid on the **reference day** has
    `is_active = true` and that `department`. Reference day = last day of the month, or
    `batch_date` if earlier (the current month is still in progress).
  - `billable_hours`: sum of `silver_timesheets.hours` worked in the month, attributed to the
    department of the SCD2 version valid on `work_date` (half-open interval
    `work_date >= valid_from AND work_date < valid_to`), so a transfer moves the hours with it.
  - `available_hours` = `headcount` × 8 × weekdays (Mon–Fri) from the 1st of the month to the
    reference day. Public holidays are not modelled.
  - `billable_utilization_pct` = `billable_hours` / `available_hours` × 100, NULL if 0.
- A department-month with expenses but no active employees gets headcount 0, hours 0 and NULL
  utilization. Department-months without any expense have no row (the grain needs a category).

Idempotency: the table is rebuilt from Silver as of `batch_date` (rows with `expense_date` /
`work_date` <= `batch_date`) and fully overwritten, so re-running a date gives the same table.
"""

from __future__ import annotations

import argparse
import uuid

from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql import functions as F

from spark_jobs.common.spark_session import get_lakehouse_root, get_spark_session, join_path

TABLE_NAME = "gold_department_finance"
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
)
HOURS_PER_DAY = 8


def _year_month(col: str) -> Column:
    return F.date_format(F.col(col), "yyyy-MM")


def expenses_by_category_month(expenses: DataFrame) -> DataFrame:
    """Expense total (EUR) and count per `(department, category, year_month)`."""
    return expenses.groupBy(
        "department", "category", _year_month("expense_date").alias("year_month")
    ).agg(
        F.round(F.sum("amount_eur"), 2).alias("total_expense_eur"),
        F.count(F.lit(1)).alias("expense_count"),
    )


def month_calendar(year_months: DataFrame, batch_date: str) -> DataFrame:
    """Reference day and weekday count for each `year_month` (column of 'yyyy-MM' strings)."""
    month_start = F.to_date(F.concat(F.col("year_month"), F.lit("-01")))
    ref_day = F.least(F.last_day(month_start), F.to_date(F.lit(batch_date)))
    days = F.sequence(F.col("month_start"), F.col("ref_day"))
    return (
        year_months.select("year_month")
        .distinct()
        .withColumn("month_start", month_start)
        .withColumn("ref_day", ref_day)
        .withColumn(
            "weekdays",
            F.size(F.filter(days, lambda d: F.dayofweek(d).between(2, 6))),  # Mon=2 … Fri=6
        )
    )


def headcount_by_department_month(scd2: DataFrame, calendar: DataFrame) -> DataFrame:
    """Active employees per department on each month's reference day (point-in-time)."""
    valid = scd2.filter(F.col("is_active")).select("emp_id", "department", "valid_from", "valid_to")
    joined = valid.join(
        F.broadcast(calendar.select("year_month", "ref_day")),
        (F.col("ref_day") >= F.col("valid_from")) & (F.col("ref_day") < F.col("valid_to")),
    )
    return joined.groupBy("department", "year_month").agg(
        F.countDistinct("emp_id").alias("headcount")
    )


def hours_by_department_month(timesheets: DataFrame, scd2: DataFrame) -> DataFrame:
    """Hours per department and month, department taken from the version valid on `work_date`."""
    ts = timesheets.select("emp_id", "work_date", "hours").alias("ts")
    emp = scd2.select("emp_id", "valid_from", "valid_to", "department").alias("emp")
    joined = ts.join(
        emp,
        (F.col("ts.emp_id") == F.col("emp.emp_id"))
        & (F.col("ts.work_date") >= F.col("emp.valid_from"))
        & (F.col("ts.work_date") < F.col("emp.valid_to")),
    )
    return joined.groupBy(
        F.col("emp.department").alias("department"),
        _year_month("ts.work_date").alias("year_month"),
    ).agg(F.sum("ts.hours").alias("billable_hours"))


def build(
    expenses: DataFrame, timesheets: DataFrame, scd2: DataFrame, batch_date: str
) -> DataFrame:
    """Expense rows on the full grain with the department-month figures joined on."""
    by_category = expenses_by_category_month(expenses)
    calendar = month_calendar(by_category, batch_date)
    headcount = headcount_by_department_month(scd2, calendar)
    hours = hours_by_department_month(timesheets, scd2)

    zero = F.lit(0)
    available = F.col("headcount") * F.lit(HOURS_PER_DAY) * F.col("weekdays")
    return (
        by_category.join(F.broadcast(calendar.select("year_month", "weekdays")), "year_month")
        .join(headcount, ["department", "year_month"], "left")
        .join(hours, ["department", "year_month"], "left")
        .withColumn("headcount", F.coalesce(F.col("headcount"), zero).cast("long"))
        .withColumn("billable_hours", F.round(F.coalesce(F.col("billable_hours"), zero), 2))
        .withColumn("available_hours", available.cast("double"))
        .withColumn(
            "billable_utilization_pct",
            F.when(
                F.col("available_hours") != 0,
                F.round(F.col("billable_hours") / F.col("available_hours") * 100, 2),
            ),
        )
        .select(*OUTPUT_COLUMNS)
    )


def run(
    spark: SparkSession,
    batch_date: str,
    lakehouse_root: str | None = None,
    run_id: str | None = None,
) -> DataFrame:
    """Rebuild `gold/gold_department_finance` as of `batch_date` (full overwrite)."""
    lakehouse = get_lakehouse_root(lakehouse_root)
    run_id = run_id or f"manual_{uuid.uuid4().hex[:8]}"

    def silver(table: str) -> DataFrame:
        return spark.read.format("delta").load(join_path(lakehouse, "silver", table))

    as_of = F.to_date(F.lit(batch_date))
    expenses = silver("silver_expenses").filter(F.col("expense_date") <= as_of)
    timesheets = silver("silver_timesheets").filter(F.col("work_date") <= as_of)
    result = build(expenses, timesheets, silver("silver_employees_scd2"), batch_date).select(
        *OUTPUT_COLUMNS,
        as_of.alias("_as_of_date"),
        F.lit(run_id).alias("_run_id"),
        F.current_timestamp().alias("_gold_updated_at"),
    )
    (
        result.write.format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .save(join_path(lakehouse, "gold", TABLE_NAME))
    )
    return result


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Build gold_department_finance.")
    parser.add_argument("--batch-date", required=True, help="Logical batch date (YYYY-MM-DD).")
    parser.add_argument("--lakehouse-root", default=None, help="Override Lakehouse root path.")
    parser.add_argument("--run-id", default=None, help="Orchestrator run identifier.")
    return parser.parse_args()


if __name__ == "__main__":
    args = parse_args()
    spark = get_spark_session("gold-department-finance")
    try:
        run(spark, args.batch_date, args.lakehouse_root, args.run_id)
    finally:
        spark.stop()
