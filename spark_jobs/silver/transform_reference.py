"""Silver job: `bronze/projects` -> `silver/silver_projects` + `silver_quarantine/projects`.

`projects` is a full-load reference table (one CSV, ~800 rows), so the Silver table is rebuilt
from the current Bronze snapshot and overwritten on every run (idempotent, like `silver_clients`).
`silver_invoices` uses it for the orphan `project_id` check, and Gold joins it for budgets.

1. Normalize: trim strings (empty -> NULL), `budget_eur` as double.
2. Validate and route failing rows to quarantine with `dq_reasons: array<string>`:
   `missing_project_id`, `missing_client_id`, `invalid_status` (not in the spec's
   `Planned`/`Active`/`Completed`/`OnHold`), `invalid_budget` (NULL or <= 0) and
   `unknown_client` (no match in `silver_clients`; only checked when that table exists,
   so `transform_clients` should run first).
3. Deduplicate valid rows by `project_id`. Tie-breaker: latest `_ingested_at`, then highest
   `budget_eur`, then `client_id`, `status` ascending. It is a pure function of row values,
   so re-runs pick the same row. (The dev data has 800 distinct ids; this guards the holdout.)
4. Audit: ERROR checks (non-null and unique `project_id`, row reconciliation: valid +
   quarantined + duplicates removed = Bronze rows) and WARN checks (quarantine ratio > 1%,
   count per quarantine reason).

Reference: `docs/STUDENT_ASSIGNMENT.md` (Sections 3.1, 4.2.B.4) and `docs/SILVER_PLAN.md`.
"""

from __future__ import annotations

import argparse
import uuid

from pyspark.sql import Column, DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from dq.framework import DQCheckResult, enforce_dq_gate, write_audit_results
from spark_jobs.common.bronze_io import path_exists, write_daily
from spark_jobs.common.spark_session import get_lakehouse_root, get_spark_session, join_path
from spark_jobs.silver.hr_dq import make_result, ratio_result

TABLE_NAME = "silver_projects"
VALID_STATUSES = ("Planned", "Active", "Completed", "OnHold")
QUARANTINE_RATIO_MAX = 0.01
REASONS = (
    "missing_project_id",
    "missing_client_id",
    "invalid_status",
    "invalid_budget",
    "unknown_client",
)
OUTPUT_COLUMNS = (
    "project_id",
    "client_id",
    "budget_eur",
    "status",
    "_batch_date",
    "_source_file",
    "_ingested_at",
)


def _clean_str(column_name: str) -> Column:
    trimmed = F.trim(F.col(column_name))
    return F.when(F.length(trimmed) == 0, F.lit(None).cast("string")).otherwise(trimmed)


def normalize(bronze_df: DataFrame, batch_date: str) -> DataFrame:
    return bronze_df.select(
        _clean_str("project_id").alias("project_id"),
        _clean_str("client_id").alias("client_id"),
        F.col("budget_eur").cast("double").alias("budget_eur"),
        _clean_str("status").alias("status"),
        F.to_date(F.lit(batch_date)).alias("_batch_date"),
        F.col("_source_file"),
        F.col("_ingested_at"),
    )


def evaluate(projects_df: DataFrame, client_ids: DataFrame | None) -> DataFrame:
    """Attach `dq_reasons`; `client_ids` is a one-column (`client_id`) frame or None."""
    df = projects_df
    if client_ids is not None:
        known = client_ids.select(F.col("client_id").alias("_known_client_id")).distinct()
        df = df.join(F.broadcast(known), F.col("client_id") == F.col("_known_client_id"), "left")
        unknown_client = F.col("client_id").isNotNull() & F.col("_known_client_id").isNull()
    else:
        unknown_client = F.lit(False)
    reasons = F.array(
        F.when(F.col("project_id").isNull(), F.lit("missing_project_id")),
        F.when(F.col("client_id").isNull(), F.lit("missing_client_id")),
        F.when(
            F.col("status").isNull() | ~F.col("status").isin(*VALID_STATUSES),
            F.lit("invalid_status"),
        ),
        F.when(F.col("budget_eur").isNull() | (F.col("budget_eur") <= 0), F.lit("invalid_budget")),
        F.when(unknown_client, F.lit("unknown_client")),
    )
    return df.withColumn("dq_reasons", F.filter(reasons, lambda r: r.isNotNull())).select(
        *OUTPUT_COLUMNS, "dq_reasons"
    )


def deduplicate(valid_df: DataFrame) -> DataFrame:
    """One row per `project_id`; `_duplicate_count` keeps the number of valid copies."""
    tie_break = Window.partitionBy("project_id").orderBy(
        F.col("_ingested_at").desc(),
        F.col("budget_eur").desc(),
        F.col("client_id").asc(),
        F.col("status").asc(),
    )
    return (
        valid_df.withColumn("_rn", F.row_number().over(tie_break))
        .withColumn("_duplicate_count", F.count(F.lit(1)).over(Window.partitionBy("project_id")))
        .filter(F.col("_rn") == 1)
        .drop("_rn")
    )


def project_checks(
    *,
    silver_df: DataFrame,
    quarantine_df: DataFrame,
    bronze_count: int,
    valid_before_dedup: int,
    batch_date: str,
    run_id: str,
) -> list[DQCheckResult]:
    common = {"run_id": run_id, "batch_date": batch_date, "table_name": TABLE_NAME}
    silver_count = silver_df.count()
    quarantine_count = quarantine_df.count()
    duplicates_removed = valid_before_dedup - silver_count
    reason_counts = {
        r["reason"]: r["n"]
        for r in quarantine_df.select(F.explode("dq_reasons").alias("reason"))
        .groupBy("reason")
        .agg(F.count(F.lit(1)).alias("n"))
        .collect()
    }
    results = [
        make_result(
            **common,
            check_name="not_null_project_id",
            severity="ERROR",
            failed_count=silver_df.filter(F.col("project_id").isNull()).count(),
            total_count=silver_count,
        ),
        make_result(
            **common,
            check_name="unique_project_id",
            severity="ERROR",
            failed_count=silver_count - silver_df.select("project_id").distinct().count(),
            total_count=silver_count,
        ),
        make_result(
            **common,
            check_name="row_reconciliation",
            severity="ERROR",
            failed_count=abs(bronze_count - (silver_count + quarantine_count + duplicates_removed)),
            total_count=bronze_count,
        ),
        ratio_result(
            **common,
            check_name="quarantine_ratio",
            failed_count=quarantine_count,
            total_count=bronze_count,
            max_ratio=QUARANTINE_RATIO_MAX,
        ),
    ]
    results += [
        make_result(
            **common,
            check_name=f"quarantine_{reason}",
            severity="WARN",
            failed_count=reason_counts.get(reason, 0),
            total_count=bronze_count,
        )
        for reason in REASONS
    ]
    return results


def run(
    spark: SparkSession,
    batch_date: str,
    lakehouse_root: str | None = None,
    run_id: str | None = None,
) -> tuple[DataFrame, DataFrame]:
    """Rebuild `silver_projects` from the current Bronze snapshot and run its DQ gate."""
    lakehouse = get_lakehouse_root(lakehouse_root)
    resolved_run_id = run_id or f"manual-{batch_date}-{uuid.uuid4().hex[:8]}"
    bronze_path = join_path(lakehouse, "bronze", "projects")
    clients_path = join_path(lakehouse, "silver", "silver_clients")
    silver_path = join_path(lakehouse, "silver", TABLE_NAME)
    quarantine_path = join_path(lakehouse, "silver_quarantine", "projects")
    audit_path = join_path(lakehouse, "dq", "dq_audit_results")

    bronze_df = spark.read.format("delta").load(bronze_path)
    bronze_count = bronze_df.count()

    if path_exists(spark, join_path(clients_path, "_delta_log")):
        client_ids = spark.read.format("delta").load(clients_path).select("client_id")
    else:
        print(f"[{TABLE_NAME}] silver_clients not found, skipping the unknown_client check")
        client_ids = None

    evaluated = (
        evaluate(normalize(bronze_df, batch_date), client_ids)
        .withColumn("_run_id", F.lit(resolved_run_id))
        .withColumn("_silver_updated_at", F.current_timestamp())
        .cache()
    )
    valid_df = evaluated.filter(F.size("dq_reasons") == 0).drop("dq_reasons")
    quarantine_df = evaluated.filter(F.size("dq_reasons") > 0)
    valid_before_dedup = valid_df.count()

    (
        deduplicate(valid_df)
        .write.format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .save(silver_path)
    )
    write_daily(quarantine_df, quarantine_path, batch_date)

    silver_df = spark.read.format("delta").load(silver_path)
    results = project_checks(
        silver_df=silver_df,
        quarantine_df=quarantine_df,
        bronze_count=bronze_count,
        valid_before_dedup=valid_before_dedup,
        batch_date=batch_date,
        run_id=resolved_run_id,
    )
    write_audit_results(spark, results, audit_path)
    evaluated.unpersist()
    enforce_dq_gate(results)
    quarantine_written = spark.read.format("delta").load(quarantine_path)
    return silver_df, quarantine_written.filter(
        F.col("_batch_date") == F.to_date(F.lit(batch_date))
    )


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Transform bronze/projects into silver_projects.")
    parser.add_argument("--batch-date", required=True, help="Logical batch date (YYYY-MM-DD).")
    parser.add_argument("--lakehouse-root", default=None, help="Override Lakehouse root path.")
    parser.add_argument("--run-id", default=None, help="Orchestrator run identifier.")
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    spark = get_spark_session("silver-transform-reference")
    try:
        silver_df, quarantine_df = run(spark, args.batch_date, args.lakehouse_root, args.run_id)
        print(
            f"Silver projects batch_date={args.batch_date}: "
            f"valid={silver_df.count()}, quarantined={quarantine_df.count()}"
        )
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
