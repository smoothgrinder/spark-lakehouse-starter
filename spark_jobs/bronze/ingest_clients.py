"""Reference Bronze ingestion job for the `clients` full-load dataset.

This module serves as the canonical reference pattern for Bronze ingestion:
- Explicit raw schema (no silent lossy casting)
- Standardized technical metadata (`_batch_date`, `_ingested_at`, `_source_file`)
- Idempotent Delta write
- Bronze DQ checks persisted to `dq_audit_results` (see `spark_jobs/bronze/common.py`)

Note: `clients` is a full-load table so overwriting the Delta table is
idempotent. For daily partitioned tables (`employees`, `timesheets`,
`fx_rates`, `invoices`, `expenses`, `crm_events`, `employee_surveys`),
partition by `_batch_date` and replace only the target `_batch_date`
(e.g., via `option("replaceWhere", f"_batch_date = '{batch_date}'")` or
`DeltaTable.delete(...)` followed by `append`).
"""

from __future__ import annotations

import argparse
import uuid

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StringType, StructField, StructType

from dq.framework import enforce_dq_gate, write_audit_results
from spark_jobs.bronze.common import BronzeDataset, audit_path_for, bronze_checks, read_csv_raw
from spark_jobs.common.spark_session import (
    get_lakehouse_root,
    get_landing_root,
    get_spark_session,
    join_path,
)

CLIENTS_RAW_SCHEMA = StructType(
    [
        StructField("client_id", StringType(), nullable=True),
        StructField("client_name", StringType(), nullable=True),
        StructField("tier", StringType(), nullable=True),
    ]
)

# DQ contract of `bronze/clients` (same Bronze checks as all other datasets).
CLIENTS_DATASET = BronzeDataset(
    name="clients",
    reader=read_csv_raw,
    required_columns=("client_id", "client_name", "tier"),
    key_columns=("client_id",),
    full_load_file="clients.csv",
)


def ingest_clients(
    spark: SparkSession,
    batch_date: str,
    landing_root: str | None = None,
    lakehouse_root: str | None = None,
    run_id: str | None = None,
) -> DataFrame:
    """Read raw `clients.csv`, write idempotently to `bronze/clients` Delta and audit it."""
    resolved_landing = get_landing_root(landing_root)
    resolved_lakehouse = get_lakehouse_root(lakehouse_root)

    source_path = join_path(resolved_landing, "clients", "clients.csv")
    target_path = join_path(resolved_lakehouse, "bronze", "clients")

    raw_df = spark.read.option("header", "true").schema(CLIENTS_RAW_SCHEMA).csv(source_path)

    bronze_df = (
        raw_df.withColumn("_batch_date", F.to_date(F.lit(batch_date)))
        .withColumn("_ingested_at", F.current_timestamp())
        .withColumn("_source_file", F.input_file_name())
    )

    (
        bronze_df.write.format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .save(target_path)
    )

    written = spark.read.format("delta").load(target_path)
    results = bronze_checks(
        written,
        CLIENTS_DATASET,
        run_id=run_id or f"manual-{batch_date}-{uuid.uuid4().hex[:8]}",
        batch_date=batch_date,
    )
    write_audit_results(spark, results, audit_path_for(resolved_lakehouse))
    enforce_dq_gate(results)
    return bronze_df


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Ingest raw clients.csv into Bronze Delta.")
    parser.add_argument("--batch-date", required=True, help="Logical batch date (YYYY-MM-DD).")
    parser.add_argument("--run-id", default=None, help="Orchestrator run identifier.")
    parser.add_argument("--landing-root", default=None, help="Override Landing Zone path.")
    parser.add_argument("--lakehouse-root", default=None, help="Override Lakehouse root path.")
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    spark = get_spark_session("bronze-ingest-clients")
    try:
        df = ingest_clients(
            spark,
            batch_date=args.batch_date,
            landing_root=args.landing_root,
            lakehouse_root=args.lakehouse_root,
            run_id=args.run_id,
        )
        print(f"Ingested {df.count()} rows into bronze/clients for batch_date={args.batch_date}")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
