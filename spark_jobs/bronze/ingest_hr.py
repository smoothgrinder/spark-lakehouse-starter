"""Bronze ingestion for the HR domain: `employees` (daily CSV) and `timesheets` (daily Parquet).

- `employees/date=<batch_date>/part-000.csv` -> `bronze/employees` (every daily snapshot is
  kept as its own `_batch_date` partition; Silver builds SCD Type 2 from them)
- `timesheets/date=<batch_date>/part-000.parquet` -> `bronze/timesheets` (native Parquet types)

Duplicates and anomalies (hours <= 0 / > 24, NULL project_id, zombie entries) are kept
as delivered; they are measured here and handled in Silver.
See `spark_jobs/bronze/common.py` for the shared Bronze contract.
"""

from __future__ import annotations

from pyspark.sql import SparkSession

from spark_jobs.bronze.common import (
    BronzeDataset,
    ingest_datasets,
    parse_bronze_args,
    read_csv_raw,
    read_parquet_native,
    run_bronze_cli,
)

EMPLOYEES = BronzeDataset(
    name="employees",
    reader=read_csv_raw,
    required_columns=(
        "emp_id",
        "full_name",
        "department",
        "role",
        "seniority_level",
        "hourly_rate_eur",
        "hire_date",
        "last_promotion_date",
        "work_mode",
        "distance_km",
        "manager_id",
        "is_active",
        "termination_date",
        "churn_type",
        "snapshot_date",
    ),
    key_columns=("emp_id",),
)
TIMESHEETS = BronzeDataset(
    name="timesheets",
    reader=read_parquet_native,
    required_columns=("ts_id", "emp_id", "project_id", "work_date", "hours"),
    key_columns=("ts_id",),
)
DATASETS = (EMPLOYEES, TIMESHEETS)


def run(
    spark: SparkSession,
    batch_date: str,
    landing_root: str | None = None,
    lakehouse_root: str | None = None,
    run_id: str | None = None,
) -> dict[str, int]:
    """Ingest all datasets of this job for `batch_date`; returns rows written per table."""
    return ingest_datasets(
        spark,
        DATASETS,
        batch_date,
        landing_root=landing_root,
        lakehouse_root=lakehouse_root,
        run_id=run_id,
    )


def main() -> None:
    run_bronze_cli(
        "bronze-ingest-hr",
        DATASETS,
        parse_bronze_args("Ingest employees & timesheets into Bronze Delta."),
    )


if __name__ == "__main__":
    main()
