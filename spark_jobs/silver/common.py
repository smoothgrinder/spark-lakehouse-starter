"""Shared building blocks for Silver jobs (reads from Bronze, quarantine, idempotent writes).

Silver contract (`docs/STUDENT_ASSIGNMENT.md`, Section 4.2.B):
- Silver reads Bronze Delta tables, never the landing files.
- Typing happens here: a value that is present but does not parse is NOT turned into a
  silent NULL; the row goes to `silver_quarantine/<dataset>` with a `dq_reasons` entry.
- Zero silent data loss: every source row of a batch ends up as valid, quarantined or
  deduplicated, proven by `check_reconciliation` in `dq_audit_results`.
- Idempotency: daily tables replace only their `_batch_date` partition (Delta
  `replaceWhere`); dimension tables rebuilt from history are overwritten.
"""

from __future__ import annotations

import argparse
import uuid
from collections.abc import Callable, Sequence

from delta.tables import DeltaTable
from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql import functions as F

from spark_jobs.bronze.common import iter_dates, validate_batch_date, write_daily_partition
from spark_jobs.common.spark_session import get_spark_session, join_path

__all__ = [
    "bronze_path",
    "collect_reasons",
    "default_run_id",
    "parse_date",
    "quarantine_path",
    "read_bronze_partition",
    "run_silver_cli",
    "silver_path",
    "use_corrected_time_parser",
    "write_daily_partition",
    "write_full_table",
    "write_quarantine",
]


# ---------------------------------------------------------------------------
# Paths
# ---------------------------------------------------------------------------
def bronze_path(lakehouse_root: str, dataset: str) -> str:
    return join_path(lakehouse_root, "bronze", dataset)


def silver_path(lakehouse_root: str, table: str) -> str:
    return join_path(lakehouse_root, "silver", table)


def quarantine_path(lakehouse_root: str, dataset: str) -> str:
    return join_path(lakehouse_root, "silver_quarantine", dataset)


def use_corrected_time_parser(spark: SparkSession) -> None:
    """Make unparseable date strings return NULL instead of raising SparkUpgradeException.

    With Spark's default `EXCEPTION` policy a string that the legacy parser would accept but
    the new one rejects (e.g. "2026-01-15T10:00" for `yyyy-MM-dd`) fails the whole job; we
    want such values in quarantine instead.
    """
    spark.conf.set("spark.sql.legacy.timeParserPolicy", "CORRECTED")


def default_run_id(batch_date: str) -> str:
    return f"manual-{batch_date}-{uuid.uuid4().hex[:8]}"


# ---------------------------------------------------------------------------
# Reading Bronze
# ---------------------------------------------------------------------------
def read_bronze_partition(spark: SparkSession, lakehouse_root: str, dataset: str, batch_date: str):
    """Rows of one Bronze daily partition (`_batch_date = batch_date`)."""
    return (
        spark.read.format("delta")
        .load(bronze_path(lakehouse_root, dataset))
        .filter(F.col("_batch_date") == F.to_date(F.lit(batch_date)))
    )


# ---------------------------------------------------------------------------
# Typing helpers (pure column expressions, unit-testable without Delta)
# ---------------------------------------------------------------------------
def clean_str(column_name: str) -> Column:
    """Trim a string column; blank strings become NULL."""
    trimmed = F.trim(F.col(column_name).cast("string"))
    return F.when(F.length(trimmed) == 0, F.lit(None).cast("string")).otherwise(trimmed)


def parse_date(column_name: str) -> Column:
    """Parse ISO `yyyy-MM-dd` or European `dd.MM.yyyy` into DATE (NULL if neither matches).

    Already-typed DATE/TIMESTAMP columns are cast directly. Use together with
    `unparseable(...)` so a non-empty value that fails to parse is quarantined.
    """
    raw = clean_str(column_name)
    return F.coalesce(
        F.to_date(raw, "yyyy-MM-dd"),
        F.to_date(raw, "dd.MM.yyyy"),
    )


def parse_double(column_name: str) -> Column:
    """Cast to DOUBLE; non-numeric strings become NULL (pair with `unparseable`)."""
    return clean_str(column_name).cast("double")


def parse_bool(column_name: str) -> Column:
    """Map `true/false`, `1/0`, `yes/no` (any case) to BOOLEAN; anything else -> NULL."""
    raw = F.lower(clean_str(column_name))
    return (
        F.when(raw.isin("true", "1", "yes", "y", "t"), F.lit(True))
        .when(raw.isin("false", "0", "no", "n", "f"), F.lit(False))
        .otherwise(F.lit(None).cast("boolean"))
    )


def unparseable(raw_column: str, parsed: Column) -> Column:
    """True when the raw value is present but its typed version is NULL."""
    return clean_str(raw_column).isNotNull() & parsed.isNull()


def collect_reasons(*rules: tuple[Column, str]) -> Column:
    """Build `dq_reasons: array<string>` from `(failing_condition, reason)` pairs.

    A NULL condition counts as not failing, so the array only holds real failures.
    """
    return F.filter(
        F.array(*[F.when(F.coalesce(cond, F.lit(False)), F.lit(reason)) for cond, reason in rules]),
        lambda reason: reason.isNotNull(),
    )


# ---------------------------------------------------------------------------
# Writes
# ---------------------------------------------------------------------------
def write_full_table(df: DataFrame, target_path: str) -> None:
    """Overwrite a table rebuilt from history (older versions stay in Delta time travel)."""
    df.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(target_path)


def write_quarantine(spark: SparkSession, df: DataFrame, path: str, batch_date: str) -> None:
    """Replace the quarantine rows of `batch_date` (never duplicates on re-runs).

    `df` must contain the `_batch_date` column the table is partitioned by.
    """
    if DeltaTable.isDeltaTable(spark, path):
        DeltaTable.forPath(spark, path).delete(f"_batch_date = DATE '{batch_date}'")
        if not df.isEmpty():
            df.write.format("delta").mode("append").partitionBy("_batch_date").save(path)
    else:
        df.write.format("delta").mode("overwrite").partitionBy("_batch_date").save(path)


# ---------------------------------------------------------------------------
# CLI shared by Silver jobs
# ---------------------------------------------------------------------------
def parse_silver_args(description: str) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=description)
    parser.add_argument("--batch-date", required=True, help="Logical batch date (YYYY-MM-DD).")
    parser.add_argument(
        "--end-date",
        default=None,
        help="Optional inclusive end date: process every day from --batch-date to --end-date "
        "in one Spark session (fast local backfill, same result as one run per day).",
    )
    parser.add_argument("--run-id", default=None, help="Orchestrator run identifier.")
    parser.add_argument("--lakehouse-root", default=None, help="Override Lakehouse root path.")
    return parser.parse_args()


def run_silver_cli(
    app_name: str,
    run: Callable[..., dict[str, int]],
    args: argparse.Namespace,
    label: str,
) -> None:
    """Run a Silver job for one day or an inclusive date range; prints one line per day."""
    spark = get_spark_session(app_name)
    try:
        for day in iter_dates(validate_batch_date(args.batch_date), args.end_date):
            counts = run(spark, day, lakehouse_root=args.lakehouse_root, run_id=args.run_id)
            summary = ", ".join(f"{k}={v}" for k, v in counts.items())
            print(f"[silver] {label} batch_date={day}: {summary}")
    finally:
        spark.stop()


def select_existing(df: DataFrame, columns: Sequence[str]) -> DataFrame:
    """Select `columns` that exist in `df` (keeps optional lineage columns optional)."""
    return df.select(*[c for c in columns if c in df.columns])
