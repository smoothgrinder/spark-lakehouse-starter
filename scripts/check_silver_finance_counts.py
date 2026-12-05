"""Verify `silver_projects`, `silver_invoices`, `silver_expenses` against `docs/SANITY_CHECKS.md`.

Run inside the Spark container after building Bronze for 2026-01-01..2026-01-14 and running
`transform_fx_rates.py --batch-date 2026-01-14` and
`transform_invoices_expenses.py --batch-date 2026-01-01 --end-date 2026-01-14`:
    spark-submit --master spark://spark-master:7077 \
        /opt/workspace/scripts/check_silver_finance_counts.py

Exit code 1 if any value differs from the expected numbers (Days 1-14, v0.3.1).
"""

from __future__ import annotations

import argparse
import sys

from pyspark.sql import functions as F

from spark_jobs.common.spark_session import get_lakehouse_root, get_spark_session, join_path
from spark_jobs.silver.common import parse_date, use_corrected_time_parser

ISO_DATE_PATTERN = r"^\d{4}-\d{2}-\d{2}$"
EU_DATE_PATTERN = r"^\d{2}\.\d{2}\.\d{4}$"

# docs/SANITY_CHECKS.md v0.3.1, section 1 (Days 1-14). Values marked "derived" follow from
# the documented ones (e.g. 4,445 raw - 43 orphans = 4,402 if there are no other bad rows).
EXPECTED: dict[str, int] = {
    "silver_projects rows": 800,
    "invoices raw rows": 4_445,
    "invoices EU issued_at parsed": 441,
    "invoices EU paid_at parsed": 274,
    "invoices unparseable dates": 0,
    "invoices quarantined as orphan": 43,
    "silver_invoices rows (derived)": 4_402,
    "silver_invoices credit notes": 450,
    "silver_invoices unpaid": 1_335,
    "silver_invoices NULL amount_eur": 0,
    "expenses raw rows": 7_191,
    "silver_expenses rows": 6_552,
    "expenses removed as duplicates (derived)": 639,
    "silver_expenses NULL amount_eur": 0,
}


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--start", default="2026-01-01")
    parser.add_argument("--end", default="2026-01-14")
    parser.add_argument("--lakehouse-root", default=None)
    args = parser.parse_args()

    spark = get_spark_session("check-silver-finance-counts")
    use_corrected_time_parser(spark)
    mismatches = 0
    try:
        root = get_lakehouse_root(args.lakehouse_root)

        def load(*parts: str):
            return spark.read.format("delta").load(join_path(root, *parts))

        def in_range(df):
            return df.filter(F.col("_batch_date").between(args.start, args.end))

        bronze_inv = in_range(load("bronze", "invoices"))
        inv = in_range(load("silver", "silver_invoices"))
        inv_q = in_range(load("silver_quarantine", "invoices"))
        bronze_exp = in_range(load("bronze", "expenses"))
        exp = in_range(load("silver", "silver_expenses"))

        def parsed(col: str, pattern: str) -> int:
            return bronze_inv.filter(
                F.trim(col).rlike(pattern) & parse_date(col).isNotNull()
            ).count()

        def bad(col: str):
            present = F.coalesce(F.length(F.trim(col)), F.lit(0)) > 0
            return present & parse_date(col).isNull()

        unparseable = bronze_inv.filter(
            bad("issued_at") | F.col("issued_at").isNull() | bad("paid_at")
        ).count()
        iso_issued = parsed("issued_at", ISO_DATE_PATTERN)

        metrics = {
            "silver_projects rows": load("silver", "silver_projects").count(),
            "invoices raw rows": bronze_inv.count(),
            "invoices EU issued_at parsed": parsed("issued_at", EU_DATE_PATTERN),
            "invoices EU paid_at parsed": parsed("paid_at", EU_DATE_PATTERN),
            "invoices unparseable dates": unparseable,
            "invoices quarantined as orphan": inv_q.filter(
                F.array_contains("dq_reasons", "orphan_project_id")
            ).count(),
            "silver_invoices rows (derived)": inv.count(),
            "silver_invoices credit notes": inv.filter("is_credit_note").count(),
            "silver_invoices unpaid": inv.filter("paid_date IS NULL").count(),
            "silver_invoices NULL amount_eur": inv.filter("amount_eur IS NULL").count(),
            "expenses raw rows": bronze_exp.count(),
            "silver_expenses rows": exp.count(),
            "expenses removed as duplicates (derived)": bronze_exp.count()
            - exp.count()
            - in_range(load("silver_quarantine", "expenses")).count(),
            "silver_expenses NULL amount_eur": exp.filter("amount_eur IS NULL").count(),
        }
        compare = (args.start, args.end) == ("2026-01-01", "2026-01-14")

        print(f"\nSilver finance sanity check {args.start} .. {args.end}")
        print(f"{'metric':42} {'actual':>10} {'expected':>10}  result")
        for label, actual in metrics.items():
            expected = EXPECTED.get(label) if compare else None
            if expected is None:
                result, shown = "", "-"
            else:
                ok = actual == expected
                mismatches += 0 if ok else 1
                result, shown = ("OK" if ok else "DIFF"), f"{expected:,}"
            print(f"{label:42} {actual:>10,} {shown:>10}  {result}")

        print("\nInvoice quarantine reasons:")
        inv_q.select(F.explode("dq_reasons").alias("reason")).groupBy("reason").count().show()
        eur_total = inv.agg(F.round(F.sum("net_amount_eur"), 2)).first()[0] or 0.0
        print(f"Invoices with an ISO issued_at: {iso_issued:,}")
        print(f"Net invoiced revenue (EUR, sum of net_amount_eur): {eur_total:,}")
        if compare:
            print("RESULT:", "ALL OK" if mismatches == 0 else f"{mismatches} mismatch(es)")
    finally:
        spark.stop()
    sys.exit(1 if mismatches else 0)


if __name__ == "__main__":
    main()
