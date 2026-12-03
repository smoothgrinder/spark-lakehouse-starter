"""Bronze layer Data Quality gate runner.

Validates all 10 Bronze Delta tables for a logical `batch_date`:
- Delta table existence
- Expected raw + technical metadata schema (`_batch_date`, `_ingested_at`, `_source_file`)
- Non-empty partition checks (handling weekday-only `fx_rates` and wave-only `employee_surveys`)
- `_batch_date` consistency and non-null `_ingested_at` / `_source_file`

Persists check results idempotently to `<lakehouse_root>/dq/dq_audit_results` and
raises `DQGateFailedError` if any ERROR check fails.
"""

from __future__ import annotations

import argparse
import uuid
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import datetime, timezone

from delta.tables import DeltaTable
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from dq.checks import check_batch_date, check_expected_schema, check_non_empty_partition
from dq.framework import (
    DQCheckResult,
    _parse_batch_date,
    check_not_null,
    enforce_dq_gate,
    write_audit_results,
)
from spark_jobs.common.spark_session import get_lakehouse_root, get_spark_session, join_path

BRONZE_METADATA_COLUMNS: tuple[str, ...] = ("_batch_date", "_ingested_at", "_source_file")


@dataclass(frozen=True)
class BronzeTableSpec:
    """Validation specification for a single Bronze Delta table."""

    table_name: str
    source_columns: tuple[str, ...]
    is_daily: bool
    partition_mode: str  # "mandatory" | "weekday_only" | "optional"

    @property
    def expected_columns(self) -> tuple[str, ...]:
        return (*self.source_columns, *BRONZE_METADATA_COLUMNS)


BRONZE_TABLE_SPECS: tuple[BronzeTableSpec, ...] = (
    BronzeTableSpec(
        table_name="clients",
        source_columns=("client_id", "client_name", "tier"),
        is_daily=False,
        partition_mode="mandatory",
    ),
    BronzeTableSpec(
        table_name="projects",
        source_columns=("project_id", "client_id", "budget_eur", "status"),
        is_daily=False,
        partition_mode="mandatory",
    ),
    BronzeTableSpec(
        table_name="survey_questions",
        source_columns=("question_id", "dimension", "scale_min", "scale_max", "prompt_text"),
        is_daily=False,
        partition_mode="mandatory",
    ),
    BronzeTableSpec(
        table_name="employees",
        source_columns=(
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
        is_daily=True,
        partition_mode="mandatory",
    ),
    BronzeTableSpec(
        table_name="timesheets",
        source_columns=("ts_id", "emp_id", "project_id", "work_date", "hours"),
        is_daily=True,
        partition_mode="mandatory",
    ),
    BronzeTableSpec(
        table_name="fx_rates",
        source_columns=("rate_date", "currency_from", "currency_to", "rate"),
        is_daily=True,
        partition_mode="weekday_only",
    ),
    BronzeTableSpec(
        table_name="invoices",
        source_columns=(
            "inv_id",
            "client_id",
            "project_id",
            "amount",
            "currency",
            "issued_at",
            "paid_at",
        ),
        is_daily=True,
        partition_mode="mandatory",
    ),
    BronzeTableSpec(
        table_name="expenses",
        source_columns=("exp_id", "department", "category", "amount", "currency", "expense_date"),
        is_daily=True,
        partition_mode="mandatory",
    ),
    BronzeTableSpec(
        table_name="crm_events",
        source_columns=("event_id", "client_id", "event_type", "timestamp", "payload"),
        is_daily=True,
        partition_mode="mandatory",
    ),
    BronzeTableSpec(
        table_name="employee_surveys",
        source_columns=(
            "survey_id",
            "emp_id",
            "submitted_at",
            "enps_score",
            "overall_comment",
            "answers",
        ),
        is_daily=True,
        partition_mode="optional",
    ),
)


def validate_bronze_table(
    spark: SparkSession,
    spec: BronzeTableSpec,
    *,
    batch_date: str,
    lakehouse_root: str,
    run_id: str,
) -> list[DQCheckResult]:
    """Run Bronze DQ checks for a single table spec."""
    parsed_date = _parse_batch_date(batch_date)
    table_path = join_path(lakehouse_root, "bronze", spec.table_name)

    if not DeltaTable.isDeltaTable(spark, table_path):
        is_weekend = parsed_date.weekday() >= 5
        allow_missing_table = spec.partition_mode == "optional" or (
            spec.partition_mode == "weekday_only" and is_weekend
        )
        return [
            DQCheckResult(
                run_id=run_id,
                batch_date=parsed_date,
                layer="bronze",
                table_name=spec.table_name,
                check_name="table_exists",
                severity="ERROR",
                status="PASS" if allow_missing_table else "FAIL",
                failed_count=0 if allow_missing_table else 1,
                total_count=0,
                checked_at=datetime.now(timezone.utc),
            )
        ]

    full_df = spark.read.format("delta").load(table_path)
    results: list[DQCheckResult] = [
        check_expected_schema(
            full_df,
            spec.expected_columns,
            run_id=run_id,
            batch_date=parsed_date,
            layer="bronze",
            table_name=spec.table_name,
            severity="ERROR",
        )
    ]

    if spec.is_daily and "_batch_date" in full_df.columns:
        target_df = full_df.filter(F.to_date(F.col("_batch_date")) == F.lit(parsed_date))
    else:
        target_df = full_df

    if spec.partition_mode == "mandatory":
        results.append(
            check_non_empty_partition(
                target_df,
                run_id=run_id,
                batch_date=parsed_date,
                layer="bronze",
                table_name=spec.table_name,
                allow_weekends_empty=False,
                severity="ERROR",
            )
        )
    elif spec.partition_mode == "weekday_only":
        results.append(
            check_non_empty_partition(
                target_df,
                run_id=run_id,
                batch_date=parsed_date,
                layer="bronze",
                table_name=spec.table_name,
                allow_weekends_empty=True,
                severity="ERROR",
            )
        )

    results.append(
        check_batch_date(
            target_df,
            run_id=run_id,
            batch_date=parsed_date,
            layer="bronze",
            table_name=spec.table_name,
            severity="ERROR",
        )
    )

    for meta_col in ("_ingested_at", "_source_file"):
        if meta_col in target_df.columns:
            results.append(
                check_not_null(
                    target_df,
                    meta_col,
                    run_id=run_id,
                    batch_date=parsed_date,
                    layer="bronze",
                    table_name=spec.table_name,
                    severity="ERROR",
                )
            )

    return results


def run_bronze_gate(
    spark: SparkSession,
    batch_date: str,
    lakehouse_root: str | None = None,
    run_id: str | None = None,
    table_names: Sequence[str] | None = None,
) -> list[DQCheckResult]:
    """Execute Bronze DQ checks, persist audit records, and enforce hard gate."""
    resolved_lakehouse = get_lakehouse_root(lakehouse_root)
    resolved_run_id = run_id or f"bronze-dq-{batch_date}-{uuid.uuid4().hex[:8]}"
    audit_path = join_path(resolved_lakehouse, "dq", "dq_audit_results")

    selected_specs = (
        [s for s in BRONZE_TABLE_SPECS if s.table_name in set(table_names)]
        if table_names is not None
        else list(BRONZE_TABLE_SPECS)
    )

    results: list[DQCheckResult] = []
    for spec in selected_specs:
        results.extend(
            validate_bronze_table(
                spark,
                spec,
                batch_date=batch_date,
                lakehouse_root=resolved_lakehouse,
                run_id=resolved_run_id,
            )
        )

    write_audit_results(spark, results, audit_path)
    enforce_dq_gate(results)
    return results


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Run Bronze Data Quality gate.")
    parser.add_argument("--batch-date", required=True, help="Logical batch date (YYYY-MM-DD).")
    parser.add_argument("--lakehouse-root", default=None, help="Override Lakehouse root path.")
    parser.add_argument("--run-id", default=None, help="Orchestrator run identifier.")
    parser.add_argument(
        "--tables",
        nargs="*",
        default=None,
        help="Optional subset of Bronze tables to validate (default: all 10 tables).",
    )
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    spark = get_spark_session("dq-bronze-gate")
    try:
        results = run_bronze_gate(
            spark,
            batch_date=args.batch_date,
            lakehouse_root=args.lakehouse_root,
            run_id=args.run_id,
            table_names=args.tables,
        )
        print(
            f"Bronze DQ gate PASSED for batch_date={args.batch_date} ({len(results)} checks run)."
        )
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
