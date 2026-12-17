"""Silver job: `bronze/fx_rates` -> `silver/silver_fx_rates_daily` (calendar spine + LOCF).

FX rates are delivered on weekdays only. Invoices and expenses are booked every day, so
Silver needs one rate per (`rate_date`, `currency_from`, `currency_to`) for every calendar day.

1. Read all Bronze FX rows with `_batch_date <= batch_date` (history is needed so that a
   Saturday/Sunday/holiday batch can take the last business-day rate).
2. Deduplicate Bronze per (date, pair): prefer a non-NULL rate, then the latest `_ingested_at`.
3. Build a calendar spine from the first Bronze `rate_date` to `batch_date` (`F.sequence`),
   cross-join it with every currency pair seen in Bronze, left-join the observed rates and
   forward-fill with `F.last("rate", ignorenulls=True)` over the pair ordered by date (LOCF).
4. Write only the `batch_date` partition (`_batch_date = rate_date`), idempotently.

Derived columns: `is_filled` (True when the rate was carried forward) and `source_rate_date`
(the business day the rate comes from).

Audit (ERROR): rate not NULL, rate > 0, unique (date, pair), every pair present, non-empty
partition. WARN: rate carried forward more than `MAX_FILL_DAYS` days (stale rate).

Reference: `docs/STUDENT_ASSIGNMENT.md` (Sections 3.4, 4.2.B.3) and `docs/SANITY_CHECKS.md`.
"""

from __future__ import annotations

import argparse
import uuid

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from dq.checks import check_non_empty_partition
from dq.framework import DQCheckResult, check_not_null, enforce_dq_gate, write_audit_results
from spark_jobs.common.bronze_io import write_daily
from spark_jobs.common.spark_session import get_lakehouse_root, get_spark_session, join_path
from spark_jobs.silver.hr_dq import make_result

TABLE_NAME = "silver_fx_rates_daily"
PAIR_COLUMNS = ("currency_from", "currency_to")
KEY_COLUMNS = ("rate_date", *PAIR_COLUMNS)
# Friday -> Monday is 3 days; a 1-day holiday next to a weekend gives 4.
MAX_FILL_DAYS = 4
OUTPUT_COLUMNS = (
    "rate_date",
    "currency_from",
    "currency_to",
    "rate",
    "is_filled",
    "source_rate_date",
    "_batch_date",
)


def observed_rates(bronze_fx: DataFrame, batch_date: str) -> DataFrame:
    """One observed rate per (date, pair) up to `batch_date`."""
    tie_break = Window.partitionBy(*KEY_COLUMNS).orderBy(
        F.col("rate").isNull().asc(),
        F.col("_ingested_at").desc(),
        F.col("rate").asc(),
    )
    return (
        bronze_fx.withColumn("rate_date", F.to_date("rate_date", "yyyy-MM-dd"))
        .filter(F.col("rate_date").isNotNull())
        .filter(F.col("rate_date") <= F.to_date(F.lit(batch_date)))
        .withColumn("_rn", F.row_number().over(tie_break))
        .filter(F.col("_rn") == 1)
        .select(*KEY_COLUMNS, "rate")
    )


def build_daily_rates(observed: DataFrame, batch_date: str) -> DataFrame:
    """Calendar spine x pairs, forward-filled, restricted to `batch_date`."""
    spine = observed.agg(F.min("rate_date").alias("_start")).select(
        F.explode(F.sequence(F.col("_start"), F.to_date(F.lit(batch_date)))).alias("rate_date")
    )
    pairs = observed.select(*PAIR_COLUMNS).distinct()
    grid = spine.crossJoin(pairs).join(
        observed.withColumnRenamed("rate", "_observed_rate"), list(KEY_COLUMNS), "left"
    )
    locf = (
        Window.partitionBy(*PAIR_COLUMNS)
        .orderBy("rate_date")
        .rowsBetween(Window.unboundedPreceding, Window.currentRow)
    )
    return (
        grid.withColumn("rate", F.last("_observed_rate", ignorenulls=True).over(locf))
        .withColumn(
            "source_rate_date",
            F.last(
                F.when(F.col("_observed_rate").isNotNull(), F.col("rate_date")), ignorenulls=True
            ).over(locf),
        )
        .withColumn("is_filled", F.col("_observed_rate").isNull())
        .filter(F.col("rate_date") == F.to_date(F.lit(batch_date)))
        .withColumn("_batch_date", F.col("rate_date"))
        .select(*OUTPUT_COLUMNS)
    )


def fx_checks(
    silver_day: DataFrame, expected_pairs: int, batch_date: str, run_id: str
) -> list[DQCheckResult]:
    scope = {"run_id": run_id, "batch_date": batch_date, "table_name": TABLE_NAME}
    total = silver_day.count()
    distinct_keys = silver_day.select(*KEY_COLUMNS).distinct().count()
    non_positive = silver_day.filter(F.col("rate") <= 0).count()
    stale = silver_day.filter(F.datediff("rate_date", "source_rate_date") > MAX_FILL_DAYS).count()

    def count_check(name: str, severity: str, failed: int) -> DQCheckResult:
        return make_result(
            **scope, check_name=name, severity=severity, failed_count=failed, total_count=total
        )

    return [
        check_non_empty_partition(silver_day, **scope, layer="silver"),
        check_not_null(silver_day, "rate", **scope, layer="silver"),
        count_check("rate_positive", "ERROR", non_positive),
        count_check("unique_rate_date_pair", "ERROR", total - distinct_keys),
        count_check("all_pairs_present", "ERROR", max(expected_pairs - total, 0)),
        count_check("stale_rate", "WARN", stale),
    ]


def run(
    spark: SparkSession,
    batch_date: str,
    lakehouse_root: str | None = None,
    run_id: str | None = None,
) -> DataFrame | None:
    """Build the `batch_date` partition of `silver_fx_rates_daily`. None if no Bronze history."""
    lakehouse = get_lakehouse_root(lakehouse_root)
    resolved_run_id = run_id or f"manual-{batch_date}-{uuid.uuid4().hex[:8]}"
    bronze_path = join_path(lakehouse, "bronze", "fx_rates")
    silver_path = join_path(lakehouse, "silver", TABLE_NAME)
    audit_path = join_path(lakehouse, "dq", "dq_audit_results")

    bronze_fx = (
        spark.read.format("delta")
        .load(bronze_path)
        .filter(F.col("_batch_date") <= F.to_date(F.lit(batch_date)))
    )
    observed = observed_rates(bronze_fx, batch_date).cache()
    if observed.limit(1).count() == 0:
        print(f"[{TABLE_NAME}] no Bronze FX rates on or before {batch_date}, skipping")
        observed.unpersist()
        return None

    expected_pairs = observed.select(*PAIR_COLUMNS).distinct().count()
    silver_day = (
        build_daily_rates(observed, batch_date)
        .withColumn("_run_id", F.lit(resolved_run_id))
        .withColumn("_silver_updated_at", F.current_timestamp())
        .cache()
    )
    write_daily(silver_day, silver_path, batch_date)

    results = fx_checks(silver_day, expected_pairs, batch_date, resolved_run_id)
    write_audit_results(spark, results, audit_path)
    observed.unpersist()
    silver_day.unpersist()
    enforce_dq_gate(results)
    return silver_day


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Build silver_fx_rates_daily.")
    parser.add_argument("--batch-date", required=True, help="Logical batch date (YYYY-MM-DD).")
    parser.add_argument("--lakehouse-root", default=None, help="Override Lakehouse root path.")
    parser.add_argument("--run-id", default=None, help="Orchestrator run identifier.")
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    spark = get_spark_session("silver-transform-fx-rates")
    try:
        out = run(spark, args.batch_date, args.lakehouse_root, args.run_id)
        if out is not None:
            filled = out.filter("is_filled").count()
            print(
                f"Silver fx_rates batch_date={args.batch_date}: "
                f"rows={out.count()}, forward_filled={filled}"
            )
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
