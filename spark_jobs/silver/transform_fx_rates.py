"""Silver FX calendar spine & forward-fill (LOCF) for `silver_fx_rates_daily`.

The FX feed only delivers weekdays, but every downstream conversion (invoices,
expenses) needs a rate for *every* calendar day. This job:

1. Types `bronze/fx_rates` (string columns) and deduplicates on
   `(rate_date, currency_from, currency_to)` (latest ingestion wins).
2. Builds a complete calendar spine `first rate date .. batch_date`, cross-joined with
   every currency pair seen in Bronze (6 pairs: EUR/USD/CZK in both directions).
3. Left-joins the real rates and forward-fills Saturdays, Sundays and holidays with
   `last(rate, ignorenulls=True)` over a per-pair window (last observation carried forward).
4. Writes `silver/silver_fx_rates_daily` and records DQ results.

Idempotent by construction: the table is fully recomputed from Bronze up to `batch_date`,
so re-running a date (or running a later date) never duplicates rows.

Reference: `docs/STUDENT_ASSIGNMENT.md` (Sections 3.4, 4.2.B.3) and `docs/SANITY_CHECKS.md`
(Days 1-14 -> 84 rows = 14 days x 6 pairs, 0 NULL rates).
"""

from __future__ import annotations

import argparse
import uuid
from datetime import datetime, timezone

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from dq.framework import (
    DQCheckResult,
    check_not_null,
    enforce_dq_gate,
    write_audit_results,
)
from spark_jobs.common.spark_session import (
    get_lakehouse_root,
    get_spark_session,
    join_path,
)

PAIR_COLUMNS = ["currency_from", "currency_to"]
KEY_COLUMNS = ["rate_date", *PAIR_COLUMNS]


def _typed_deduplicated_rates(bronze_df: DataFrame) -> DataFrame:
    """Cast raw Bronze strings to types, drop unusable rows and keep one rate per key."""
    typed = bronze_df.select(
        F.to_date("rate_date").alias("rate_date"),
        F.upper(F.trim("currency_from")).alias("currency_from"),
        F.upper(F.trim("currency_to")).alias("currency_to"),
        F.col("rate").cast("double").alias("rate"),
        F.col("_ingested_at"),
    ).filter(
        F.col("rate_date").isNotNull()
        & F.col("currency_from").isNotNull()
        & F.col("currency_to").isNotNull()
        & F.col("rate").isNotNull()
        & (F.col("rate") > 0)
    )

    # Deterministic tie-breaker: newest ingestion first, then the lower rate.
    latest_first = Window.partitionBy(*KEY_COLUMNS).orderBy(
        F.col("_ingested_at").desc(), F.col("rate").asc()
    )
    return (
        typed.withColumn("_rn", F.row_number().over(latest_first))
        .filter(F.col("_rn") == 1)
        .drop("_rn", "_ingested_at")
    )


def build_fx_daily(bronze_df: DataFrame, batch_date: str) -> DataFrame:
    """Return the daily FX table (spine + LOCF) for `first rate date .. batch_date`."""
    spark = bronze_df.sparkSession
    end_date = F.to_date(F.lit(batch_date))

    rates = _typed_deduplicated_rates(bronze_df).filter(F.col("rate_date") <= end_date)

    first_date = rates.agg(F.min("rate_date")).first()[0]
    if first_date is None:
        raise ValueError(f"No usable bronze/fx_rates rows on or before {batch_date}.")

    # Calendar spine: one row per day x currency pair.
    days = spark.range(1).select(
        F.explode(F.sequence(F.lit(first_date), end_date)).alias("rate_date")
    )
    pairs = rates.select(*PAIR_COLUMNS).distinct()
    spine = days.crossJoin(pairs)

    # Forward-fill: carry the most recent known rate forward within each pair.
    up_to_today = (
        Window.partitionBy(*PAIR_COLUMNS)
        .orderBy("rate_date")
        .rowsBetween(Window.unboundedPreceding, Window.currentRow)
    )
    return (
        spine.join(rates.withColumnRenamed("rate", "_raw_rate"), on=KEY_COLUMNS, how="left")
        .withColumn("rate", F.last("_raw_rate", ignorenulls=True).over(up_to_today))
        .withColumn("is_forward_filled", F.col("_raw_rate").isNull())
        .drop("_raw_rate")
        .withColumn("_batch_date", F.to_date(F.lit(batch_date)))
        .withColumn("_silver_updated_at", F.current_timestamp())
        .select(
            "rate_date",
            "currency_from",
            "currency_to",
            "rate",
            "is_forward_filled",
            "_batch_date",
            "_silver_updated_at",
        )
    )


def _spine_complete_check(
    df: DataFrame, *, run_id: str, batch_date: str, table_name: str
) -> DQCheckResult:
    """Hard check: exactly one row per (day, pair), i.e. rows == days x distinct pairs."""
    total = df.count()
    stats = df.agg(
        F.countDistinct("rate_date").alias("days"),
        F.countDistinct(*PAIR_COLUMNS).alias("pairs"),
        F.countDistinct(*KEY_COLUMNS).alias("keys"),
    ).first()
    expected = stats["days"] * stats["pairs"]
    failed = abs(total - expected) + (total - stats["keys"])
    return DQCheckResult(
        run_id=run_id,
        batch_date=datetime.strptime(batch_date, "%Y-%m-%d").date(),
        layer="silver",
        table_name=table_name,
        check_name="calendar_spine_complete_unique",
        severity="ERROR",
        status="PASS" if failed == 0 else "FAIL",
        failed_count=int(failed),
        total_count=int(total),
        checked_at=datetime.now(timezone.utc),
    )


def run(
    spark: SparkSession,
    batch_date: str,
    lakehouse_root: str | None = None,
    run_id: str | None = None,
) -> DataFrame:
    """Build `silver/silver_fx_rates_daily` using calendar spine + LOCF."""
    resolved_lakehouse = get_lakehouse_root(lakehouse_root)
    resolved_run_id = run_id or f"manual-{batch_date}-{uuid.uuid4().hex[:8]}"

    bronze_path = join_path(resolved_lakehouse, "bronze", "fx_rates")
    silver_path = join_path(resolved_lakehouse, "silver", "silver_fx_rates_daily")
    audit_path = join_path(resolved_lakehouse, "dq", "dq_audit_results")

    silver_df = build_fx_daily(spark.read.format("delta").load(bronze_path), batch_date)

    (
        silver_df.write.format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .save(silver_path)
    )

    # Run the DQ checks on what was actually persisted.
    persisted = spark.read.format("delta").load(silver_path)
    results = [
        check_not_null(
            persisted,
            "rate",
            run_id=resolved_run_id,
            batch_date=batch_date,
            layer="silver",
            table_name="silver_fx_rates_daily",
            severity="ERROR",
        ),
        _spine_complete_check(
            persisted,
            run_id=resolved_run_id,
            batch_date=batch_date,
            table_name="silver_fx_rates_daily",
        ),
    ]
    write_audit_results(spark, results, audit_path)
    enforce_dq_gate(results)
    return persisted


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Build silver_fx_rates_daily.")
    parser.add_argument("--batch-date", required=True, help="Logical batch date (YYYY-MM-DD).")
    parser.add_argument("--lakehouse-root", default=None, help="Override Lakehouse root path.")
    parser.add_argument("--run-id", default=None, help="Orchestrator run identifier.")
    return parser.parse_args()


if __name__ == "__main__":
    args = parse_args()
    spark = get_spark_session("silver-transform-fx-rates")
    try:
        result_df = run(spark, args.batch_date, args.lakehouse_root, args.run_id)
        print(
            f"Silver FX complete for batch_date={args.batch_date}: "
            f"rows={result_df.count()}, "
            f"forward_filled={result_df.filter('is_forward_filled').count()}"
        )
    finally:
        spark.stop()
