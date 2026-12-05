"""Verify the HR Silver tables against `docs/SANITY_CHECKS.md` (v0.3.1) and summarize Silver DQ.

Run inside the Spark container after building Bronze and running both HR Silver jobs for
2026-01-01..2026-01-14 (`--end-date` processes the whole range in one call):
    spark-submit --master spark://spark-master:7077 \
        /opt/workspace/scripts/check_silver_hr_counts.py

After the full 200-day backfill (SANITY_CHECKS section 1.C):
    spark-submit ... check_silver_hr_counts.py --start 2026-01-01 --end 2026-07-19

Any other range prints the counts without comparing them. Exit code 1 on a mismatch.
Re-run the Silver jobs and this script to prove idempotency: the numbers must not change.
"""

from __future__ import annotations

import argparse
import sys

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from spark_jobs.common.spark_session import get_lakehouse_root, get_spark_session, join_path

Expected = int | tuple[int, int]  # exact value or inclusive range

EXPECTED: dict[tuple[str, str], dict[str, Expected]] = {
    # Section 1.B: Days 1-14
    ("2026-01-01", "2026-01-14"): {
        "timesheets bronze rows": 36_368,
        "timesheets valid rows": (26_709, 26_711),
        "timesheets quarantined rows": (6_340, 6_342),
        "timesheets valid + quarantined (= distinct ts_id)": 33_051,
        "timesheets deduplicated rows": 3_317,
        "timesheets quarantined post_termination": 0,
        "timesheets reconciliation FAIL rows": 0,
        "employees current versions": 1_200,
        "employees terminated (current is_active = false)": 0,
    },
    # Section 1.C: full 200-day development backfill
    ("2026-01-01", "2026-07-19"): {
        "timesheets bronze rows": 507_382,
        "timesheets raw post-termination rows (bronze)": 4_035,
        "timesheets reconciliation FAIL rows": 0,
        "employees current versions": 1_200,
        "employees SCD2 versions": 1_399,
        "employees terminated (current is_active = false)": 113,
    },
}
EARLIEST_TERMINATION_200D = "2026-02-24"


def _delta(spark: SparkSession, root: str, *parts: str) -> DataFrame:
    return spark.read.format("delta").load(join_path(root, *parts))


def _in_range(df: DataFrame, start: str, end: str, column: str = "_batch_date") -> DataFrame:
    return df.filter(F.col(column).between(F.lit(start), F.lit(end)))


def collect_metrics(spark: SparkSession, root: str, start: str, end: str) -> dict[str, int]:
    bronze_ts = _in_range(_delta(spark, root, "bronze", "timesheets"), start, end)
    valid = _in_range(_delta(spark, root, "silver", "silver_timesheets"), start, end)
    quarantine = _in_range(_delta(spark, root, "silver_quarantine", "timesheets"), start, end)
    scd2 = _delta(spark, root, "silver", "silver_employees_scd2")
    emp_quarantine = _in_range(_delta(spark, root, "silver_quarantine", "employees"), start, end)
    audit = _in_range(
        _delta(spark, root, "dq", "dq_audit_results").filter(F.col("layer") == "silver"),
        start,
        end,
        column="batch_date",
    )
    current = scd2.filter(F.col("is_current"))

    m: dict[str, int] = {}
    m["timesheets bronze rows"] = bronze_ts.count()
    m["timesheets valid rows"] = valid.count()
    m["timesheets quarantined rows"] = quarantine.count()
    m["timesheets valid + quarantined (= distinct ts_id)"] = (
        valid.select("ts_id").union(quarantine.select("ts_id")).distinct().count()
    )
    m["timesheets deduplicated rows"] = (
        m["timesheets bronze rows"] - m["timesheets valid rows"] - m["timesheets quarantined rows"]
    )
    for reason in ("missing_project_id", "non_positive_hours", "hours_over_24", "post_termination"):
        m[f"timesheets quarantined {reason}"] = quarantine.filter(
            F.array_contains("dq_reasons", reason)
        ).count()
    m["timesheets raw post-termination rows (bronze)"] = (
        bronze_ts.join(current.select("emp_id", "termination_date"), "emp_id")
        .filter(F.col("work_date") >= F.col("termination_date"))
        .count()
    )
    m["timesheets reconciliation FAIL rows"] = audit.filter(
        (F.col("table_name") == "silver_timesheets")
        & (F.col("check_name") == "reconciliation_no_silent_loss")
        & (F.col("status") == "FAIL")
    ).count()

    m["employees current versions"] = current.count()
    m["employees SCD2 versions"] = scd2.count()
    m["employees terminated (current is_active = false)"] = current.filter(
        ~F.col("is_active")
    ).count()
    m["employees quarantined snapshot rows"] = emp_quarantine.count()
    return m


def _matches(actual: int, expected: Expected) -> bool:
    if isinstance(expected, tuple):
        return expected[0] <= actual <= expected[1]
    return actual == expected


def _show(expected: Expected) -> str:
    if isinstance(expected, tuple):
        return f"{expected[0]:,}-{expected[1]:,}"
    return f"{expected:,}"


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--start", default="2026-01-01")
    parser.add_argument("--end", default="2026-01-14")
    parser.add_argument("--lakehouse-root", default=None)
    args = parser.parse_args()

    spark = get_spark_session("check-silver-hr-counts")
    mismatches = 0
    try:
        root = get_lakehouse_root(args.lakehouse_root)
        metrics = collect_metrics(spark, root, args.start, args.end)
        expected_values = EXPECTED.get((args.start, args.end), {})

        scd2 = _delta(spark, root, "silver", "silver_employees_scd2")
        as_of = scd2.agg(F.max("_batch_date")).first()[0]
        print(f"\nHR Silver sanity check {args.start} .. {args.end}")
        print(f"silver_employees_scd2 built as of {as_of} (must equal --end)")
        if expected_values and str(as_of) != args.end:
            mismatches += 1
            print("DIFF: run transform_employees_scd2 for --end before checking")

        print(f"{'metric':52} {'actual':>10} {'expected':>15}  result")
        for label, actual in metrics.items():
            expected = expected_values.get(label)
            if expected is None:
                result, shown = "", "-"
            else:
                ok = _matches(actual, expected)
                mismatches += 0 if ok else 1
                result, shown = ("OK" if ok else "DIFF"), _show(expected)
            print(f"{label:52} {actual:>10,} {shown:>15}  {result}")

        if (args.start, args.end) == ("2026-01-01", "2026-07-19"):
            earliest = scd2.filter(F.col("is_current")).agg(F.min("termination_date")).first()[0]
            ok = str(earliest) == EARLIEST_TERMINATION_200D
            mismatches += 0 if ok else 1
            print(
                f"{'employees earliest termination_date':52} {str(earliest):>10} "
                f"{EARLIEST_TERMINATION_200D:>15}  {'OK' if ok else 'DIFF'}"
            )

        print("\nSilver HR DQ audit results by table and status:")
        (
            _in_range(
                _delta(spark, root, "dq", "dq_audit_results"), args.start, args.end, "batch_date"
            )
            .filter(F.col("table_name").isin("silver_employees_scd2", "silver_timesheets"))
            .groupBy("table_name", "status")
            .count()
            .orderBy("table_name", "status")
            .show(truncate=False)
        )
        if expected_values:
            print("RESULT:", "ALL OK" if mismatches == 0 else f"{mismatches} mismatch(es)")
    finally:
        spark.stop()
    sys.exit(1 if mismatches else 0)


if __name__ == "__main__":
    main()
