"""Shared building blocks for all Bronze ingestion jobs.

Bronze contract (`docs/STUDENT_ASSIGNMENT.md`, Section 4.2.A):
- Zero lossy transformations: CSV/JSON business columns are kept as the raw delivered
  strings (raw date strings, nested JSON `payload` / `answers` as raw JSON text),
  Parquet keeps its native types, and JSONL tables additionally keep the full raw
  line in `_raw_record` so any record can be replayed byte-for-byte.
- Technical metadata on every row: `_batch_date`, `_ingested_at`, `_source_file`.
- Idempotency: daily tables are partitioned by `_batch_date` and only the target
  partition is atomically replaced (Delta `replaceWhere`); full loads overwrite the
  table (older snapshots stay available through Delta time travel).
- DQ: every table writes its Bronze checks to `dq_audit_results` in ONE call; the
  job raises `DQGateFailedError` after auditing when a hard check fails.
- Backfill (`--end-date`): days are processed in chunks (default 31). Per chunk every daily
  table gets ONE Delta write (`replaceWhere _batch_date IN (...)` over the days that have
  files), the checks run per day on the cached chunk and the audit is written once per
  chunk. Results are identical to day-by-day runs, but the number of Delta commits drops
  ~30x, which matters on a Windows bind mount where every commit lists `_delta_log`.
"""

from __future__ import annotations

import argparse
import uuid
from collections.abc import Callable, Iterator, Sequence
from dataclasses import dataclass
from datetime import date, timedelta
from functools import reduce

from delta.tables import DeltaTable
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import DateType, StringType, StructField, StructType

from dq.checks import check_duplicate_rate, check_non_empty_partition, check_required_columns
from dq.framework import DQCheckResult, check_not_null, enforce_dq_gate, write_audit_results
from spark_jobs.common.spark_session import (
    get_lakehouse_root,
    get_landing_root,
    get_spark_session,
    join_path,
)

METADATA_COLUMNS: tuple[str, ...] = ("_batch_date", "_ingested_at", "_source_file")
RAW_RECORD_COLUMN = "_raw_record"

Reader = Callable[[SparkSession, str], DataFrame]


# ---------------------------------------------------------------------------
# Dataset specification
# ---------------------------------------------------------------------------
@dataclass(frozen=True)
class BronzeDataset:
    """Describes one Landing Zone dataset and how it lands in Bronze."""

    name: str
    reader: Reader
    required_columns: tuple[str, ...]
    key_columns: tuple[str, ...]
    full_load_file: str | None = None  # e.g. "projects.csv" for full-load datasets
    weekdays_only: bool = False  # fx_rates: no files on Saturdays/Sundays
    optional: bool = False  # employee_surveys: files only on pulse-wave days

    @property
    def is_full_load(self) -> bool:
        return self.full_load_file is not None


# ---------------------------------------------------------------------------
# Readers (no Delta dependency -> unit-testable anywhere)
# ---------------------------------------------------------------------------
def string_schema(columns: Sequence[str]) -> StructType:
    """All-string schema: values are kept exactly as delivered (no lossy casting)."""
    return StructType([StructField(c, StringType(), nullable=True) for c in columns])


def read_csv_raw(spark: SparkSession, path: str) -> DataFrame:
    """Read CSV with header; every column stays a raw string, matched by header name."""
    return (
        spark.read.option("header", "true")
        .option("inferSchema", "false")
        .option("escape", '"')
        .option("multiLine", "true")
        .csv(path)
        .withColumn("_source_file", F.input_file_name())
    )


def read_parquet_native(spark: SparkSession, path: str) -> DataFrame:
    """Read Parquet with its native, already-typed schema (lossless by definition)."""
    return spark.read.parquet(path).withColumn("_source_file", F.input_file_name())


def jsonl_reader(columns: Sequence[str]) -> Reader:
    """Build a JSONL reader: top-level fields as raw strings + the full raw line.

    Nested objects/arrays declared as strings (e.g. `payload`, `answers`) are kept
    as their raw JSON text. Malformed lines keep `_raw_record` and NULL fields, so
    nothing is silently dropped (a NULL key is reported by the Bronze DQ checks).
    """
    schema = string_schema(columns)

    def _read(spark: SparkSession, path: str) -> DataFrame:
        lines = spark.read.text(path).filter(F.trim(F.col("value")) != "")
        return lines.select(
            F.from_json(F.col("value"), schema).alias("_r"),
            F.col("value").alias(RAW_RECORD_COLUMN),
            F.input_file_name().alias("_source_file"),
        ).select("_r.*", RAW_RECORD_COLUMN, "_source_file")

    return _read


def json_array_reader(columns: Sequence[str]) -> Reader:
    """Build a reader for a file holding one JSON array of objects (fx_rates, catalog)."""
    schema = string_schema(columns)

    def _read(spark: SparkSession, path: str) -> DataFrame:
        return (
            spark.read.option("multiLine", "true")
            .schema(schema)
            .json(path)
            .withColumn("_source_file", F.input_file_name())
        )

    return _read


def add_metadata(df: DataFrame, batch_date: str) -> DataFrame:
    """Append `_batch_date` and `_ingested_at` (readers already set `_source_file`)."""
    return df.withColumn("_batch_date", F.to_date(F.lit(batch_date))).withColumn(
        "_ingested_at", F.current_timestamp()
    )


# ---------------------------------------------------------------------------
# Paths & dates
# ---------------------------------------------------------------------------
def validate_batch_date(batch_date: str) -> str:
    """Return `batch_date` as canonical ISO string (raises on invalid input)."""
    return date.fromisoformat(batch_date).isoformat()


def iter_dates(start: str, end: str | None = None) -> Iterator[str]:
    """Yield ISO dates from `start` to `end` inclusive (single day when `end` is None)."""
    current = date.fromisoformat(start)
    last = date.fromisoformat(end) if end else current
    if last < current:
        raise ValueError(f"end date {last} is before start date {current}")
    while current <= last:
        yield current.isoformat()
        current += timedelta(days=1)


def daily_partition_path(landing_root: str, dataset: str, batch_date: str) -> str:
    """Landing path of one Hive-style daily partition: `<dataset>/date=YYYY-MM-DD`."""
    return join_path(landing_root, dataset, f"date={batch_date}")


def has_data_files(spark: SparkSession, path: str) -> bool:
    """True if `path` is a data file or a directory containing at least one data file."""
    jvm = spark.sparkContext._jvm
    hadoop_path = jvm.org.apache.hadoop.fs.Path(path)
    fs = hadoop_path.getFileSystem(spark.sparkContext._jsc.hadoopConfiguration())
    if not fs.exists(hadoop_path):
        return False
    if fs.isFile(hadoop_path):
        return True
    for status in fs.listStatus(hadoop_path):
        name = status.getPath().getName()
        if status.isFile() and not name.startswith(("_", ".")):
            return True
    return False


# ---------------------------------------------------------------------------
# Idempotent Delta writes
# ---------------------------------------------------------------------------
def write_daily_partition(df: DataFrame, target_path: str, batch_date: str) -> None:
    """Atomically replace only the `_batch_date = batch_date` partition."""
    spark = df.sparkSession
    if DeltaTable.isDeltaTable(spark, target_path):
        (
            df.write.format("delta")
            .mode("overwrite")
            .option("replaceWhere", f"_batch_date = DATE '{batch_date}'")
            .save(target_path)
        )
    else:
        df.write.format("delta").mode("overwrite").partitionBy("_batch_date").save(target_path)


def write_daily_partitions(df: DataFrame, target_path: str, batch_dates: Sequence[str]) -> None:
    """Atomically replace exactly the `_batch_date` partitions in `batch_dates` (one commit)."""
    spark = df.sparkSession
    if DeltaTable.isDeltaTable(spark, target_path):
        days = ", ".join(f"DATE '{validate_batch_date(d)}'" for d in batch_dates)
        (
            df.write.format("delta")
            .mode("overwrite")
            .option("replaceWhere", f"_batch_date IN ({days})")
            .save(target_path)
        )
    else:
        df.write.format("delta").mode("overwrite").partitionBy("_batch_date").save(target_path)


def write_full_load(df: DataFrame, target_path: str) -> None:
    """Overwrite a full-load table (previous snapshots remain in Delta history)."""
    df.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(target_path)


# ---------------------------------------------------------------------------
# Bronze DQ
# ---------------------------------------------------------------------------
def bronze_checks(
    df: DataFrame,
    dataset: BronzeDataset,
    *,
    run_id: str,
    batch_date: str,
) -> list[DQCheckResult]:
    """Standard Bronze checks for one table/partition (written in one audit call)."""
    ctx = {
        "run_id": run_id,
        "batch_date": batch_date,
        "layer": "bronze",
        "table_name": dataset.name,
    }
    results = [
        check_non_empty_partition(
            df,
            allow_weekends_empty=dataset.weekdays_only,
            allow_empty=dataset.optional,
            **ctx,
        ),
        check_required_columns(df, [*dataset.required_columns, *METADATA_COLUMNS], **ctx),
    ]
    if all(c in df.columns for c in dataset.key_columns):
        results.append(check_not_null(df, dataset.key_columns[0], severity="WARN", **ctx))
        results.append(check_duplicate_rate(df, dataset.key_columns, **ctx))
    return results


def _empty_partition_df(spark: SparkSession, batch_date: str) -> DataFrame:
    schema = StructType([StructField("_batch_date", DateType(), nullable=True)])
    return spark.createDataFrame([], schema=schema).withColumn(
        "_batch_date", F.to_date(F.lit(batch_date))
    )


def audit_path_for(lakehouse_root: str) -> str:
    return join_path(lakehouse_root, "dq", "dq_audit_results")


# ---------------------------------------------------------------------------
# Generic ingestion
# ---------------------------------------------------------------------------
def ingest_dataset(
    spark: SparkSession,
    dataset: BronzeDataset,
    batch_date: str,
    *,
    landing_root: str,
    lakehouse_root: str,
    run_id: str,
) -> tuple[int, list[DQCheckResult]]:
    """Ingest one dataset for one `batch_date`; returns (rows written, DQ results).

    The DQ results are already persisted to `dq_audit_results`; the caller decides
    when to enforce them (after all datasets of the job are audited).
    """
    batch_date = validate_batch_date(batch_date)
    target_path = join_path(lakehouse_root, "bronze", dataset.name)
    source_path = (
        join_path(landing_root, dataset.name, dataset.full_load_file)
        if dataset.full_load_file
        else daily_partition_path(landing_root, dataset.name, batch_date)
    )

    if has_data_files(spark, source_path):
        bronze_df = add_metadata(dataset.reader(spark, source_path), batch_date)
        if dataset.is_full_load:
            write_full_load(bronze_df, target_path)
        else:
            write_daily_partition(bronze_df, target_path, batch_date)
        written = (
            spark.read.format("delta")
            .load(target_path)
            .filter(F.col("_batch_date") == F.to_date(F.lit(batch_date)))
        )
        results = bronze_checks(written, dataset, run_id=run_id, batch_date=batch_date)
        row_count = written.count()
    else:
        # Nothing delivered: allowed for weekend fx_rates and pulse surveys,
        # otherwise a hard `non_empty_partition` failure. Existing data is untouched.
        results = [
            check_non_empty_partition(
                _empty_partition_df(spark, batch_date),
                run_id=run_id,
                batch_date=batch_date,
                layer="bronze",
                table_name=dataset.name,
                allow_weekends_empty=dataset.weekdays_only,
                allow_empty=dataset.optional,
            )
        ]
        row_count = 0

    write_audit_results(spark, results, audit_path_for(lakehouse_root))
    return row_count, results


def ingest_datasets(
    spark: SparkSession,
    datasets: Sequence[BronzeDataset],
    batch_date: str,
    *,
    landing_root: str | None = None,
    lakehouse_root: str | None = None,
    run_id: str | None = None,
) -> dict[str, int]:
    """Ingest several datasets for one day, audit all of them, then enforce hard checks."""
    resolved_landing = get_landing_root(landing_root)
    resolved_lakehouse = get_lakehouse_root(lakehouse_root)
    resolved_run_id = run_id or f"manual-{batch_date}-{uuid.uuid4().hex[:8]}"

    counts: dict[str, int] = {}
    all_results: list[DQCheckResult] = []
    for dataset in datasets:
        rows, results = ingest_dataset(
            spark,
            dataset,
            batch_date,
            landing_root=resolved_landing,
            lakehouse_root=resolved_lakehouse,
            run_id=resolved_run_id,
        )
        counts[dataset.name] = rows
        all_results.extend(results)

    enforce_dq_gate(all_results)
    return counts


def _missing_day_result(
    spark: SparkSession, dataset: BronzeDataset, batch_date: str, run_id: str
) -> DQCheckResult:
    """`non_empty_partition` for a day without files (same rule as `ingest_dataset`)."""
    return check_non_empty_partition(
        _empty_partition_df(spark, batch_date),
        run_id=run_id,
        batch_date=batch_date,
        layer="bronze",
        table_name=dataset.name,
        allow_weekends_empty=dataset.weekdays_only,
        allow_empty=dataset.optional,
    )


def ingest_dataset_days(
    spark: SparkSession,
    dataset: BronzeDataset,
    days: Sequence[str],
    *,
    landing_root: str,
    lakehouse_root: str,
    run_id: str,
) -> tuple[dict[str, int], list[DQCheckResult]]:
    """Ingest several days of one DAILY dataset with a single Delta write.

    Days without files are not touched (exactly like the single-day path) and only get
    the `non_empty_partition` check. Returns (rows per day, DQ results); nothing is
    audited here, the caller writes the audit once per chunk.
    """
    days = [validate_batch_date(d) for d in days]
    target_path = join_path(lakehouse_root, "bronze", dataset.name)
    loaded = [
        d
        for d in days
        if has_data_files(spark, daily_partition_path(landing_root, dataset.name, d))
    ]
    counts = dict.fromkeys(days, 0)
    results: list[DQCheckResult] = []
    written: DataFrame | None = None
    if loaded:
        frames = [
            add_metadata(
                dataset.reader(spark, daily_partition_path(landing_root, dataset.name, d)), d
            )
            for d in loaded
        ]
        chunk_df = reduce(lambda a, b: a.unionByName(b, allowMissingColumns=True), frames)
        write_daily_partitions(chunk_df, target_path, loaded)
        written = (
            spark.read.format("delta")
            .load(target_path)
            .filter(F.col("_batch_date").isin([date.fromisoformat(d) for d in loaded]))
            .cache()
        )
        for row in written.groupBy("_batch_date").count().collect():
            counts[row["_batch_date"].isoformat()] = int(row["count"])

    for day in days:
        if day in loaded and written is not None:
            day_df = written.filter(F.col("_batch_date") == F.to_date(F.lit(day)))
            results.extend(bronze_checks(day_df, dataset, run_id=run_id, batch_date=day))
        else:
            results.append(_missing_day_result(spark, dataset, day, run_id))
    if written is not None:
        written.unpersist()
    return counts, results


def ingest_datasets_range(
    spark: SparkSession,
    datasets: Sequence[BronzeDataset],
    days: Sequence[str],
    *,
    landing_root: str | None = None,
    lakehouse_root: str | None = None,
    run_id: str | None = None,
) -> dict[str, dict[str, int]]:
    """Ingest a chunk of days for several datasets: one write per daily table, one audit call.

    Full-load datasets fall back to the single-day path (latest day of the chunk).
    Returns `{batch_date: {dataset: rows}}` and enforces the DQ gate after auditing.
    """
    days = [validate_batch_date(d) for d in days]
    resolved_landing = get_landing_root(landing_root)
    resolved_lakehouse = get_lakehouse_root(lakehouse_root)
    resolved_run_id = run_id or f"manual-{days[0]}-{days[-1]}-{uuid.uuid4().hex[:8]}"

    per_day: dict[str, dict[str, int]] = {d: {} for d in days}
    all_results: list[DQCheckResult] = []
    for dataset in datasets:
        if dataset.is_full_load:
            rows, results = ingest_dataset(
                spark,
                dataset,
                days[-1],
                landing_root=resolved_landing,
                lakehouse_root=resolved_lakehouse,
                run_id=resolved_run_id,
            )
            per_day[days[-1]][dataset.name] = rows
            all_results.extend(results)
            continue
        counts, results = ingest_dataset_days(
            spark,
            dataset,
            days,
            landing_root=resolved_landing,
            lakehouse_root=resolved_lakehouse,
            run_id=resolved_run_id,
        )
        for day, rows in counts.items():
            per_day[day][dataset.name] = rows
        all_results.extend(results)

    write_audit_results(spark, all_results, audit_path_for(resolved_lakehouse))
    enforce_dq_gate(all_results)
    return per_day


def chunked(days: Sequence[str], size: int) -> Iterator[list[str]]:
    """Split `days` into consecutive chunks of at most `size` days."""
    if size < 1:
        raise ValueError("chunk size must be >= 1")
    for start in range(0, len(days), size):
        yield list(days[start : start + size])


# ---------------------------------------------------------------------------
# CLI shared by all Bronze jobs
# ---------------------------------------------------------------------------
def parse_bronze_args(description: str) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=description)
    parser.add_argument("--batch-date", required=True, help="Logical batch date (YYYY-MM-DD).")
    parser.add_argument(
        "--end-date",
        default=None,
        help="Optional inclusive end date: ingest every day from --batch-date to --end-date "
        "in one Spark session (fast local backfill).",
    )
    parser.add_argument(
        "--chunk-days",
        type=int,
        default=31,
        help="Backfill only: days per chunk (one Delta write per table and chunk).",
    )
    parser.add_argument("--run-id", default=None, help="Orchestrator run identifier.")
    parser.add_argument("--landing-root", default=None, help="Override Landing Zone path.")
    parser.add_argument("--lakehouse-root", default=None, help="Override Lakehouse root path.")
    return parser.parse_args()


def run_bronze_cli(
    app_name: str,
    datasets: Sequence[BronzeDataset],
    args: argparse.Namespace,
) -> None:
    """Run a Bronze job for one day or an inclusive date range."""
    spark = get_spark_session(app_name)
    # INFO logs of thousands of tiny stages flood the console (and slow it down); the
    # job's own progress lines and DQ messages are printed regardless.
    spark.sparkContext.setLogLevel("WARN")
    try:
        if not args.end_date or args.end_date == args.batch_date:
            counts = ingest_datasets(
                spark,
                datasets,
                args.batch_date,
                landing_root=args.landing_root,
                lakehouse_root=args.lakehouse_root,
                run_id=args.run_id,
            )
            summary = ", ".join(f"{name}={rows}" for name, rows in counts.items())
            print(f"[bronze] batch_date={args.batch_date}: {summary}")
            return
        days = list(iter_dates(args.batch_date, args.end_date))
        for chunk in chunked(days, getattr(args, "chunk_days", 31)):
            per_day = ingest_datasets_range(
                spark,
                datasets,
                chunk,
                landing_root=args.landing_root,
                lakehouse_root=args.lakehouse_root,
                run_id=args.run_id,
            )
            for day in chunk:
                summary = ", ".join(f"{name}={rows}" for name, rows in per_day[day].items())
                print(f"[bronze] batch_date={day}: {summary}", flush=True)
            print(f"[bronze] chunk {chunk[0]} .. {chunk[-1]} done ({len(chunk)} days)", flush=True)
    finally:
        spark.stop()
