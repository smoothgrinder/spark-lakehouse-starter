"""Silver SCD Type 2 job: `bronze/employees` daily snapshots -> `silver/silver_employees_scd2`.

Design (documented in `docs/architecture.md`, Section 3):
- **As-of rebuild.** For `batch_date` D the table is rebuilt from ALL valid Bronze snapshots
  with `snapshot_date <= D` and overwritten. Bronze partitions of past days never change,
  so the result depends only on D: re-runs and backfills are idempotent by construction
  and the history is always complete (240k snapshot rows over 200 days is small).
- **Change detection** (gaps-and-islands): per `emp_id`, ordered by `snapshot_date`, a new
  version starts whenever the hash of the tracked attributes differs from the previous
  snapshot. Tracked: `department, role, hourly_rate_eur, is_active, termination_date,
  churn_type` (assignment 4.2.B.1). Unchanged consecutive snapshots collapse into one
  version; A -> B -> A gives three versions (true SCD2).
- **Interval convention: closed `[valid_from, valid_to]`.** `valid_to` = day before the next
  version's `valid_from`; the current version has `valid_to = 9999-12-31`, `is_current = true`.
  Point-in-time join: `work_date BETWEEN valid_from AND valid_to`.
- **First version** starts at `least(hire_date, first snapshot_date)`: the first observed state
  is assumed valid since hire, so a late timesheet dated before the first snapshot still
  finds its rate in the point-in-time join.
- Non-tracked attributes (`full_name, seniority_level, work_mode, ...`) are taken from the
  first snapshot of each version.
- **Quarantine** (`silver_quarantine/employees`, partition `_batch_date = D`): today's
  snapshot rows with a missing `emp_id`, or a value that is present but does not parse
  (`snapshot_date`, `hourly_rate_eur` incl. <= 0, `is_active`, dates, `distance_km`).
  Quarantined rows never enter the history.
- **Dedup**: one snapshot row per `(emp_id, snapshot_date)`; earliest `_batch_date` wins,
  then the lowest attribute hash, then `_source_file` (deterministic).
- **Reconciliation** (today's snapshot): source rows = kept + quarantined + deduplicated.
"""

from __future__ import annotations

from pyspark.sql import Column, DataFrame, SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql import types as T

from dq.checks import (
    OPEN_END_DATE,
    check_accepted_values,
    check_expected_schema,
    check_non_empty_partition,
    check_quarantine_ratio,
    check_reconciliation,
    check_row_condition,
    check_scd2_no_overlaps,
    check_scd2_single_current,
    check_unique_key,
)
from dq.framework import DQCheckResult, check_not_null, enforce_dq_gate, write_audit_results
from spark_jobs.bronze.common import audit_path_for, validate_batch_date
from spark_jobs.common.spark_session import get_lakehouse_root
from spark_jobs.silver.common import (
    bronze_path,
    clean_str,
    collect_reasons,
    default_run_id,
    parse_bool,
    parse_date,
    parse_double,
    parse_silver_args,
    quarantine_path,
    run_silver_cli,
    silver_path,
    use_corrected_time_parser,
    write_daily_partition,
    write_full_table,
)

TABLE_NAME = "silver_employees_scd2"
QUARANTINE_DATASET = "employees"

TRACKED_ATTRIBUTES: tuple[str, ...] = (
    "department",
    "role",
    "hourly_rate_eur",
    "is_active",
    "termination_date",
    "churn_type",
)
TYPE1_ATTRIBUTES: tuple[str, ...] = (
    "full_name",
    "seniority_level",
    "hire_date",
    "last_promotion_date",
    "work_mode",
    "distance_km",
    "manager_id",
)

DEPARTMENTS = ("Engineering", "Data", "Consulting", "Sales", "Finance", "Operations")
SENIORITY_LEVELS = ("Junior", "Mid", "Senior", "Lead", "Principal")
WORK_MODES = ("Remote", "Hybrid", "Onsite")
CHURN_TYPES = ("voluntary", "involuntary")

SCD2_SCHEMA = T.StructType(
    [
        T.StructField("emp_id", T.StringType()),
        T.StructField("version_number", T.IntegerType()),
        T.StructField("valid_from", T.DateType()),
        T.StructField("valid_to", T.DateType()),
        T.StructField("is_current", T.BooleanType()),
        T.StructField("department", T.StringType()),
        T.StructField("role", T.StringType()),
        T.StructField("hourly_rate_eur", T.DoubleType()),
        T.StructField("is_active", T.BooleanType()),
        T.StructField("termination_date", T.DateType()),
        T.StructField("churn_type", T.StringType()),
        T.StructField("full_name", T.StringType()),
        T.StructField("seniority_level", T.StringType()),
        T.StructField("hire_date", T.DateType()),
        T.StructField("last_promotion_date", T.DateType()),
        T.StructField("work_mode", T.StringType()),
        T.StructField("distance_km", T.DoubleType()),
        T.StructField("manager_id", T.StringType()),
        T.StructField("first_snapshot_date", T.DateType()),
        T.StructField("last_snapshot_date", T.DateType()),
        T.StructField("record_hash", T.StringType()),
        T.StructField("_batch_date", T.DateType()),
    ]
)


# ---------------------------------------------------------------------------
# Pure transformations (no Delta; unit-tested directly)
# ---------------------------------------------------------------------------
def type_snapshots(bronze_df: DataFrame) -> DataFrame:
    """Type the raw Bronze snapshot strings and attach `dq_reasons` (empty = valid)."""
    typed = bronze_df.select(
        clean_str("emp_id").alias("emp_id"),
        clean_str("full_name").alias("full_name"),
        clean_str("department").alias("department"),
        clean_str("role").alias("role"),
        clean_str("seniority_level").alias("seniority_level"),
        parse_double("hourly_rate_eur").alias("hourly_rate_eur"),
        parse_date("hire_date").alias("hire_date"),
        parse_date("last_promotion_date").alias("last_promotion_date"),
        clean_str("work_mode").alias("work_mode"),
        parse_double("distance_km").alias("distance_km"),
        clean_str("manager_id").alias("manager_id"),
        parse_bool("is_active").alias("is_active"),
        parse_date("termination_date").alias("termination_date"),
        F.lower(clean_str("churn_type")).alias("churn_type"),
        parse_date("snapshot_date").alias("snapshot_date"),
        F.col("_batch_date"),
        F.col("_source_file"),
        # raw delivered values: tell "missing" from "present but unparseable" and keep
        # them readable in the quarantine table
        F.struct(
            *[
                F.col(c).cast("string").alias(c)
                for c in (
                    "hourly_rate_eur",
                    "hire_date",
                    "last_promotion_date",
                    "distance_km",
                    "is_active",
                    "termination_date",
                    "snapshot_date",
                )
            ]
        ).alias("_raw"),
    )
    reasons = collect_reasons(
        (F.col("emp_id").isNull(), "missing_emp_id"),
        (F.col("snapshot_date").isNull(), "invalid_snapshot_date"),
        (
            F.col("hourly_rate_eur").isNull() | (F.col("hourly_rate_eur") <= 0),
            "invalid_hourly_rate_eur",
        ),
        (F.col("is_active").isNull(), "invalid_is_active"),
        (_bad("hire_date"), "invalid_hire_date"),
        (_bad("last_promotion_date"), "invalid_last_promotion_date"),
        (_bad("termination_date"), "invalid_termination_date"),
        (_bad("distance_km"), "invalid_distance_km"),
    )
    return typed.withColumn("dq_reasons", reasons)


def _bad(column: str) -> Column:
    """Raw value present (non-blank) but the typed value is NULL."""
    raw = F.trim(F.col(f"_raw.{column}"))
    return raw.isNotNull() & (F.length(raw) > 0) & F.col(column).isNull()


def attribute_hash(columns: tuple[str, ...] = TRACKED_ATTRIBUTES) -> Column:
    """Null-safe SHA-256 of the tracked attributes (change detection key)."""
    parts = [F.coalesce(F.col(c).cast("string"), F.lit("<null>")) for c in columns]
    return F.sha2(F.concat_ws("||", *parts), 256)


def dedup_snapshots(valid_df: DataFrame) -> DataFrame:
    """Keep one snapshot row per `(emp_id, snapshot_date)` with a deterministic order."""
    window = Window.partitionBy("emp_id", "snapshot_date").orderBy(
        F.col("_batch_date").asc(),
        F.col("record_hash").asc(),
        F.col("_source_file").asc_nulls_last(),
    )
    return (
        valid_df.withColumn("record_hash", attribute_hash())
        .withColumn("_rn", F.row_number().over(window))
        .filter(F.col("_rn") == 1)
        .drop("_rn")
    )


def build_scd2(snapshots: DataFrame, batch_date: str) -> DataFrame:
    """Collapse deduplicated daily snapshots into SCD2 versions (closed intervals)."""
    by_emp = Window.partitionBy("emp_id").orderBy("snapshot_date")
    flagged = snapshots.withColumn(
        "_is_change",
        F.when(
            F.lag("record_hash").over(by_emp).isNull()
            | (F.lag("record_hash").over(by_emp) != F.col("record_hash")),
            1,
        ).otherwise(0),
    ).withColumn(
        "version_number",
        F.sum("_is_change")
        .over(by_emp.rowsBetween(Window.unboundedPreceding, Window.currentRow))
        .cast("int"),
    )

    by_version = Window.partitionBy("emp_id", "version_number")
    versions = (
        flagged.withColumn("last_snapshot_date", F.max("snapshot_date").over(by_version))
        .filter(F.col("_is_change") == 1)
        .withColumnRenamed("snapshot_date", "first_snapshot_date")
    )

    next_version = Window.partitionBy("emp_id").orderBy("version_number")
    next_from = F.lead("first_snapshot_date").over(next_version)
    first_from = F.when(
        (F.col("version_number") == 1) & F.col("hire_date").isNotNull(),
        F.least(F.col("hire_date"), F.col("first_snapshot_date")),
    ).otherwise(F.col("first_snapshot_date"))

    result = (
        versions.withColumn("valid_from", first_from)
        .withColumn("_next_from", next_from)
        .withColumn(
            "valid_to",
            F.coalesce(F.date_sub(F.col("_next_from"), 1), F.lit(OPEN_END_DATE)),
        )
        .withColumn("is_current", F.col("_next_from").isNull())
        .withColumn("_batch_date", F.to_date(F.lit(batch_date)))
    )
    return result.select(*[F.col(f.name).cast(f.dataType) for f in SCD2_SCHEMA.fields])


# ---------------------------------------------------------------------------
# Job
# ---------------------------------------------------------------------------
def run(
    spark: SparkSession,
    batch_date: str,
    lakehouse_root: str | None = None,
    run_id: str | None = None,
) -> dict[str, int]:
    """Build `silver/silver_employees_scd2` as of `batch_date` + today's quarantine + DQ."""
    batch_date = validate_batch_date(batch_date)
    root = get_lakehouse_root(lakehouse_root)
    run_id = run_id or default_run_id(batch_date)
    use_corrected_time_parser(spark)
    batch_lit = F.to_date(F.lit(batch_date))

    bronze = (
        spark.read.format("delta")
        .load(bronze_path(root, "employees"))
        .filter(F.col("_batch_date") <= batch_lit)
    )
    typed = type_snapshots(bronze).cache()
    is_valid = F.size("dq_reasons") == 0

    today = typed.filter(F.col("_batch_date") == batch_lit)
    source_count = today.count()
    quarantine_df = today.filter(~is_valid).withColumn("_quarantined_at", F.current_timestamp())
    quarantined_count = quarantine_df.count()

    history = dedup_snapshots(typed.filter(is_valid).drop("dq_reasons", "_raw")).cache()
    kept_today = history.filter(F.col("_batch_date") == batch_lit).count()
    valid_today = today.filter(is_valid).count()
    deduplicated_count = valid_today - kept_today

    scd2 = build_scd2(history, batch_date).withColumn("_silver_updated_at", F.current_timestamp())
    write_full_table(scd2, silver_path(root, TABLE_NAME))
    # quarantine keeps the raw delivered strings in `_raw` next to the typed columns
    write_daily_partition(quarantine_df, quarantine_path(root, QUARANTINE_DATASET), batch_date)

    stored = spark.read.format("delta").load(silver_path(root, TABLE_NAME)).cache()
    current = stored.filter(F.col("is_current"))
    ctx = {"run_id": run_id, "batch_date": batch_date, "layer": "silver", "table_name": TABLE_NAME}
    results: list[DQCheckResult] = [
        # hard
        check_non_empty_partition(today, **ctx),
        check_expected_schema(stored, SCD2_SCHEMA, **ctx),
        check_not_null(stored, "emp_id", **ctx),
        check_not_null(stored, "valid_from", **ctx),
        check_unique_key(stored, ["emp_id", "valid_from"], **ctx),
        check_scd2_no_overlaps(stored, **ctx),
        check_scd2_single_current(stored, **ctx),
        check_reconciliation(
            source_count, kept_today, quarantined_count, deduplicated_count, **ctx
        ),
        # soft
        check_quarantine_ratio(kept_today, quarantined_count, **ctx),
        check_accepted_values(
            current, "department", DEPARTMENTS, allow_null=False, severity="WARN", **ctx
        ),
        check_accepted_values(current, "seniority_level", SENIORITY_LEVELS, severity="WARN", **ctx),
        check_accepted_values(current, "work_mode", WORK_MODES, severity="WARN", **ctx),
        check_accepted_values(current, "churn_type", CHURN_TYPES, severity="WARN", **ctx),
        check_row_condition(
            today.filter(is_valid),
            "snapshot_date <> _batch_date",
            check_name="snapshot_date_matches_batch_date",
            **ctx,
        ),
        check_row_condition(
            current,
            "NOT is_active AND termination_date IS NULL",
            check_name="inactive_without_termination_date",
            **ctx,
        ),
        check_row_condition(
            current,
            f"last_snapshot_date < DATE '{batch_date}'",
            check_name="employee_missing_from_snapshot",
            **ctx,
        ),
    ]
    write_audit_results(spark, results, audit_path_for(root))

    counts = {
        "snapshot_rows": source_count,
        "quarantined": quarantined_count,
        "deduplicated": deduplicated_count,
        "employees": current.count(),
        "versions": stored.count(),
    }
    typed.unpersist()
    history.unpersist()
    stored.unpersist()
    enforce_dq_gate(results)
    return counts


def main() -> None:
    args = parse_silver_args("Build silver_employees_scd2 from bronze/employees snapshots.")
    run_silver_cli("silver-transform-employees-scd2", run, args, label=TABLE_NAME)


if __name__ == "__main__":
    main()
