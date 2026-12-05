"""Silver job: `bronze/timesheets` -> `silver/silver_timesheets` + `silver_quarantine/timesheets`.

Processing of one `batch_date` D (documented in `docs/architecture.md`, Sections 4 and 6):
1. Read the Bronze partition `_batch_date = D` and type it.
2. Attach the employee's `termination_date` from the CURRENT version of
   `silver_employees_scd2` (built for D just before this job; the DAG enforces the order).
3. Evaluate every row: `missing_project_id`, `non_positive_hours` (hours <= 0),
   `hours_over_24`, `post_termination` (work_date >= termination_date), plus structural
   reasons (`missing_ts_id`, `missing_emp_id`, `missing_work_date`, `missing_hours`).
4. **Late duplicates across batches**: a `ts_id` already delivered in an earlier Bronze
   partition (< D) is not processed again (first delivery wins); counted as deduplicated.
5. **Deterministic tie-breaker inside the batch** (`Window.partitionBy("ts_id")`):
   a row that passes all rules wins over an invalid one; then the lowest `hours`, then
   `project_id`, `work_date`, `emp_id` ascending (NULLs last), then `_source_file`.
   Remaining ties are exact duplicates (identical content), so the result never depends
   on file order: re-runs give identical rows.
6. Kept rows without reasons -> `silver_timesheets`; kept rows with reasons ->
   `silver_quarantine/timesheets` with `dq_reasons: array<string>`. Rows with a NULL
   `ts_id` cannot be deduplicated and go to quarantine one by one.
7. Both outputs replace only their `_batch_date = D` partition (idempotent).
8. DQ in ONE audit call; `reconciliation`: source = valid + quarantined + deduplicated.
"""

from __future__ import annotations

from dataclasses import dataclass

from delta.tables import DeltaTable
from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql import types as T

from dq.checks import (
    check_duplicate_rate,
    check_expected_schema,
    check_non_empty_partition,
    check_quarantine_ratio,
    check_reconciliation,
    check_referential_integrity,
    check_row_condition,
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
    parse_date,
    parse_silver_args,
    quarantine_path,
    read_bronze_partition,
    run_silver_cli,
    silver_path,
    use_corrected_time_parser,
    write_daily_partition,
)

TABLE_NAME = "silver_timesheets"
QUARANTINE_DATASET = "timesheets"
EMPLOYEES_TABLE = "silver_employees_scd2"
MAX_HOURS = 24.0

TIMESHEETS_SCHEMA = T.StructType(
    [
        T.StructField("ts_id", T.StringType()),
        T.StructField("emp_id", T.StringType()),
        T.StructField("project_id", T.StringType()),
        T.StructField("work_date", T.DateType()),
        T.StructField("hours", T.DoubleType()),
        T.StructField("_batch_date", T.DateType()),
    ]
)
LINEAGE_COLUMNS = ("_source_file", "_ingested_at")


@dataclass(frozen=True)
class TimesheetSplit:
    """Result of evaluating one Bronze batch (all DataFrames are lazily evaluated)."""

    evaluated: DataFrame  # kept rows (after dedup) with `dq_reasons` and `termination_date`
    valid: DataFrame
    quarantine: DataFrame
    source_count: int
    in_batch_duplicates: int
    late_duplicates: int

    @property
    def deduplicated(self) -> int:
        return self.in_batch_duplicates + self.late_duplicates


# ---------------------------------------------------------------------------
# Pure transformations (no Delta; unit-tested directly)
# ---------------------------------------------------------------------------
def type_timesheets(bronze_df: DataFrame) -> DataFrame:
    """Type Bronze timesheets (native Parquet types are cast defensively)."""
    return bronze_df.select(
        clean_str("ts_id").alias("ts_id"),
        clean_str("emp_id").alias("emp_id"),
        clean_str("project_id").alias("project_id"),
        parse_date("work_date").alias("work_date"),
        F.col("hours").cast("double").alias("hours"),
        F.col("_batch_date").cast("date").alias("_batch_date"),
        _optional(bronze_df, "_source_file", "string"),
        _optional(bronze_df, "_ingested_at", "timestamp"),
    )


def _optional(df: DataFrame, column: str, dtype: str):
    """Lineage column if present, else a typed NULL (keeps the output schema stable)."""
    value = F.col(column) if column in df.columns else F.lit(None)
    return value.cast(dtype).alias(column)


def current_terminations(employees_scd2: DataFrame) -> DataFrame:
    """`(emp_id, termination_date)` from the current SCD2 version of every employee."""
    return employees_scd2.filter(F.col("is_current")).select("emp_id", "termination_date")


def evaluate(typed: DataFrame, terminations: DataFrame) -> DataFrame:
    """Attach `termination_date` and `dq_reasons` to every typed row."""
    joined = typed.join(F.broadcast(terminations), on="emp_id", how="left")
    reasons = collect_reasons(
        (F.col("ts_id").isNull(), "missing_ts_id"),
        (F.col("emp_id").isNull(), "missing_emp_id"),
        (F.col("project_id").isNull(), "missing_project_id"),
        (F.col("work_date").isNull(), "missing_work_date"),
        (F.col("hours").isNull(), "missing_hours"),
        (F.col("hours") <= 0, "non_positive_hours"),
        (F.col("hours") > MAX_HOURS, "hours_over_24"),
        (F.col("work_date") >= F.col("termination_date"), "post_termination"),
    )
    return joined.withColumn("dq_reasons", reasons)


def deduplicate(evaluated: DataFrame) -> DataFrame:
    """One row per `ts_id` (documented tie-breaker); NULL `ts_id` rows are all kept."""
    window = Window.partitionBy("ts_id").orderBy(
        (F.size("dq_reasons") == 0).desc(),
        F.col("hours").asc_nulls_last(),
        F.col("project_id").asc_nulls_last(),
        F.col("work_date").asc_nulls_last(),
        F.col("emp_id").asc_nulls_last(),
        F.col("_source_file").asc_nulls_last(),
    )
    ranked = evaluated.withColumn("_rn", F.row_number().over(window))
    return ranked.filter(F.col("ts_id").isNull() | (F.col("_rn") == 1)).drop("_rn")


def split_timesheets(
    bronze_batch: DataFrame,
    terminations: DataFrame,
    earlier_ts_ids: DataFrame | None = None,
) -> TimesheetSplit:
    """Evaluate one Bronze batch: late-duplicate removal, dedup, valid/quarantine split."""
    typed = type_timesheets(bronze_batch)
    source_count = typed.count()

    late_duplicates = 0
    if earlier_ts_ids is not None:
        earlier = earlier_ts_ids.select("ts_id").distinct()
        fresh = typed.join(earlier, on="ts_id", how="left_anti")  # NULL ts_id never matches
        late_duplicates = source_count - fresh.count()
        typed = fresh

    candidates = evaluate(typed, terminations)
    kept = deduplicate(candidates).cache()
    in_batch_duplicates = source_count - late_duplicates - kept.count()

    is_valid = F.size("dq_reasons") == 0
    valid = kept.filter(is_valid).select(
        *[f.name for f in TIMESHEETS_SCHEMA.fields], *LINEAGE_COLUMNS
    )
    quarantine = kept.filter(~is_valid).select(
        "ts_id",
        "emp_id",
        "project_id",
        "work_date",
        "hours",
        "termination_date",
        "dq_reasons",
        "_batch_date",
        *LINEAGE_COLUMNS,
    )
    return TimesheetSplit(
        evaluated=kept,
        valid=valid,
        quarantine=quarantine,
        source_count=source_count,
        in_batch_duplicates=in_batch_duplicates,
        late_duplicates=late_duplicates,
    )


# ---------------------------------------------------------------------------
# Job
# ---------------------------------------------------------------------------
def run(
    spark: SparkSession,
    batch_date: str,
    lakehouse_root: str | None = None,
    run_id: str | None = None,
) -> dict[str, int]:
    """Build the `batch_date` partition of `silver_timesheets` and its quarantine + DQ."""
    batch_date = validate_batch_date(batch_date)
    root = get_lakehouse_root(lakehouse_root)
    run_id = run_id or default_run_id(batch_date)
    use_corrected_time_parser(spark)
    batch_lit = F.to_date(F.lit(batch_date))

    employees_path = silver_path(root, EMPLOYEES_TABLE)
    if not DeltaTable.isDeltaTable(spark, employees_path):
        raise RuntimeError(
            f"{employees_path} does not exist: run transform_employees_scd2 for {batch_date} first."
        )
    employees = spark.read.format("delta").load(employees_path)

    bronze_batch = read_bronze_partition(spark, root, "timesheets", batch_date)
    earlier_ts_ids = (
        spark.read.format("delta")
        .load(bronze_path(root, "timesheets"))
        .filter(F.col("_batch_date") < batch_lit)
        .select(clean_str("ts_id").alias("ts_id"))
        .filter(F.col("ts_id").isNotNull())
    )

    split = split_timesheets(bronze_batch, current_terminations(employees), earlier_ts_ids)
    valid_df = split.valid.withColumn("_silver_updated_at", F.current_timestamp())
    quarantine_df = split.quarantine.withColumn("_quarantined_at", F.current_timestamp())

    write_daily_partition(valid_df, silver_path(root, TABLE_NAME), batch_date)
    write_daily_partition(quarantine_df, quarantine_path(root, QUARANTINE_DATASET), batch_date)

    stored = (
        spark.read.format("delta")
        .load(silver_path(root, TABLE_NAME))
        .filter(F.col("_batch_date") == batch_lit)
    )
    valid_count = stored.count()
    quarantined_count = (
        spark.read.format("delta")
        .load(quarantine_path(root, QUARANTINE_DATASET))
        .filter(F.col("_batch_date") == batch_lit)
        .count()
    )

    ctx = {"run_id": run_id, "batch_date": batch_date, "layer": "silver", "table_name": TABLE_NAME}
    results: list[DQCheckResult] = [
        # hard
        check_non_empty_partition(bronze_batch, **ctx),
        check_expected_schema(stored, TIMESHEETS_SCHEMA, **ctx),
        check_not_null(stored, "ts_id", **ctx),
        check_not_null(stored, "emp_id", **ctx),
        check_not_null(stored, "work_date", **ctx),
        check_unique_key(stored, ["ts_id"], **ctx),
        check_row_condition(
            stored,
            f"hours <= 0 OR hours > {MAX_HOURS} OR project_id IS NULL",
            check_name="valid_rows_pass_quarantine_rules",
            severity="ERROR",
            **ctx,
        ),
        check_reconciliation(
            split.source_count, valid_count, quarantined_count, split.deduplicated, **ctx
        ),
        # soft
        check_quarantine_ratio(valid_count, quarantined_count, **ctx),
        check_duplicate_rate(type_timesheets(bronze_batch), ["ts_id"], **ctx),
        check_row_condition(
            split.evaluated,
            "work_date >= termination_date",
            check_name="zombie_timesheets",
            **ctx,
        ),
        check_referential_integrity(stored, current_terminations(employees), "emp_id", **ctx),
    ]
    projects_path = bronze_path(root, "projects")
    if DeltaTable.isDeltaTable(spark, projects_path):
        projects = spark.read.format("delta").load(projects_path)
        results.append(
            check_referential_integrity(
                stored,
                projects.select(clean_str("project_id").alias("project_id")),
                "project_id",
                **ctx,
            )
        )
    write_audit_results(spark, results, audit_path_for(root))

    counts = {
        "source": split.source_count,
        "valid": valid_count,
        "quarantined": quarantined_count,
        "dedup_in_batch": split.in_batch_duplicates,
        "dedup_late": split.late_duplicates,
    }
    split.evaluated.unpersist()
    enforce_dq_gate(results)
    return counts


def main() -> None:
    args = parse_silver_args("Transform bronze/timesheets into silver_timesheets.")
    run_silver_cli("silver-transform-timesheets", run, args, label=TABLE_NAME)


if __name__ == "__main__":
    main()
