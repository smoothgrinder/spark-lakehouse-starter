"""Verify Bronze tables against `docs/SANITY_CHECKS.md` (v0.3.1) and summarize Bronze DQ.

Run inside the Spark container after ingesting 2026-01-01..2026-01-14 (section 1.A/B):
    spark-submit --master spark://spark-master:7077 /opt/workspace/scripts/check_bronze_counts.py

After the full 200-day backfill (section 1.C):
    spark-submit ... check_bronze_counts.py --start 2026-01-01 --end 2026-07-19

Any other range prints the counts without comparing them.
Exit code 1 if a value differs from SANITY_CHECKS.
Re-run the Bronze jobs and this script twice to prove idempotency: the numbers must not change.
"""

from __future__ import annotations

import argparse
import sys

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from spark_jobs.common.spark_session import get_lakehouse_root, get_spark_session, join_path

# Expected values from docs/SANITY_CHECKS.md (v0.3.1, revalidated against the R2 dataset).
EXPECTED: dict[tuple[str, str], dict[str, int]] = {
    # Section 1.A/B: Days 1-14
    ("2026-01-01", "2026-01-14"): {
        "clients rows": 300,
        "projects rows": 800,
        "survey_questions rows": 10,
        "employees rows": 16_800,
        "timesheets rows": 36_368,
        "timesheets distinct ts_id": 33_051,
        "timesheets project_id IS NULL": 3_674,
        "timesheets hours <= 0": 1_770,
        "timesheets hours > 24": 1_906,
        "fx_rates rows": 60,
        "fx_rates partitions": 10,
        "invoices rows": 4_445,
        "invoices EU-format issued_at": 441,
        "invoices EU-format paid_at": 274,
        "invoices orphan project_id": 43,
        "invoices credit notes (amount < 0)": 455,
        "invoices unpaid (paid_at IS NULL)": 1_352,
        "expenses rows": 7_191,
        "expenses distinct exp_id": 6_552,
        "crm_events rows": 42_507,
        "crm_events VIP_CORP_001": 19_151,
        "employee_surveys rows": 787,
        "employee_surveys distinct survey_id": 746,
        "employee_surveys partitions": 6,
    },
    # Section 1.C: full 200-day development backfill
    ("2026-01-01", "2026-07-19"): {
        "clients rows": 300,
        "projects rows": 800,
        "survey_questions rows": 10,
        "employees rows": 240_000,
        "employees distinct emp_id": 1_200,
        "timesheets rows": 507_382,
        "fx_rates rows": 852,
        "fx_rates partitions": 142,
        "invoices rows": 62_480,
        "expenses rows": 101_491,
        "crm_events rows": 601_497,
        "employee_surveys rows": 2_059,
        "employee_surveys partitions": 16,
        "total raw rows": 1_516_871,
    },
}

FULL_LOADS = ("clients", "projects", "survey_questions")
DAILY = (
    "employees",
    "timesheets",
    "fx_rates",
    "invoices",
    "expenses",
    "crm_events",
    "employee_surveys",
)


def _load(spark: SparkSession, root: str, table: str, start: str, end: str) -> DataFrame:
    df = spark.read.format("delta").load(join_path(root, "bronze", table))
    if table in FULL_LOADS:
        return df
    return df.filter(F.col("_batch_date").between(F.lit(start), F.lit(end)))


def collect_metrics(spark: SparkSession, root: str, start: str, end: str) -> dict[str, float]:
    t = {name: _load(spark, root, name, start, end) for name in (*FULL_LOADS, *DAILY)}
    m: dict[str, float] = {f"{name} rows": df.count() for name, df in t.items()}

    ts = t["timesheets"]
    m["timesheets distinct ts_id"] = ts.select("ts_id").distinct().count()
    m["timesheets project_id IS NULL"] = ts.filter(F.col("project_id").isNull()).count()
    m["timesheets hours <= 0"] = ts.filter(F.col("hours").cast("double") <= 0).count()
    m["timesheets hours > 24"] = ts.filter(F.col("hours").cast("double") > 24).count()

    m["fx_rates partitions"] = t["fx_rates"].select("_batch_date").distinct().count()
    m["employees distinct emp_id"] = t["employees"].select("emp_id").distinct().count()
    m["employee_surveys partitions"] = (
        t["employee_surveys"].select("_batch_date").distinct().count()
    )

    inv = t["invoices"]
    m["invoices EU-format issued_at"] = inv.filter(
        F.col("issued_at").rlike(r"^\d{2}\.\d{2}\.\d{4}$")
    ).count()
    m["invoices EU-format paid_at"] = inv.filter(
        F.col("paid_at").rlike(r"^\d{2}\.\d{2}\.\d{4}$")
    ).count()
    m["invoices orphan project_id"] = inv.filter(
        F.col("project_id").startswith("PRJ_ORPHAN")
    ).count()
    m["invoices credit notes (amount < 0)"] = inv.filter(F.col("amount").cast("double") < 0).count()
    m["invoices unpaid (paid_at IS NULL)"] = inv.filter(F.col("paid_at").isNull()).count()

    m["expenses distinct exp_id"] = t["expenses"].select("exp_id").distinct().count()
    m["crm_events VIP_CORP_001"] = (
        t["crm_events"].filter(F.col("client_id") == "VIP_CORP_001").count()
    )
    m["employee_surveys distinct survey_id"] = (
        t["employee_surveys"].select("survey_id").distinct().count()
    )
    m["total raw rows"] = sum(m[f"{name} rows"] for name in (*FULL_LOADS, *DAILY))
    return m


def audit_summary(spark: SparkSession, root: str, start: str, end: str) -> DataFrame:
    audit = spark.read.format("delta").load(join_path(root, "dq", "dq_audit_results"))
    return (
        audit.filter((F.col("layer") == "bronze") & F.col("batch_date").between(start, end))
        .groupBy("status")
        .count()
        .orderBy("status")
    )


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--start", default="2026-01-01")
    parser.add_argument("--end", default="2026-01-14")
    parser.add_argument("--lakehouse-root", default=None)
    args = parser.parse_args()

    spark = get_spark_session("check-bronze-counts")
    mismatches = 0
    try:
        root = get_lakehouse_root(args.lakehouse_root)
        metrics = collect_metrics(spark, root, args.start, args.end)
        expected_values = EXPECTED.get((args.start, args.end), {})
        compare = bool(expected_values)

        print(f"\nBronze sanity check {args.start} .. {args.end}")
        print(f"{'metric':42} {'actual':>10} {'expected':>10}  result")
        for label, actual in metrics.items():
            expected = expected_values.get(label)
            if expected is None:
                result, shown = "", "-"
            else:
                ok = actual == expected
                mismatches += 0 if ok else 1
                result, shown = ("OK" if ok else "DIFF"), f"{expected:,}"
            print(f"{label:42} {actual:>10,} {shown:>10}  {result}")

        vip = metrics["crm_events VIP_CORP_001"] / max(metrics["crm_events rows"], 1)
        print(f"\ncrm_events VIP_CORP_001 share: {vip:.2%} (SANITY_CHECKS: 45.05%)")
        print("\nBronze DQ audit results by status:")
        audit_summary(spark, root, args.start, args.end).show()

        if compare:
            print("RESULT:", "ALL OK" if mismatches == 0 else f"{mismatches} mismatch(es)")
    finally:
        spark.stop()
    sys.exit(1 if mismatches else 0)


if __name__ == "__main__":
    main()
