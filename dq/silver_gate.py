"""Silver layer Data Quality gate runner.

Validates Silver Delta tables and quarantine ratios for a logical `batch_date`:
- Delta table existence (allowing uncreated `optional` survey tables on non-wave days)
- Expected columns & non-null primary/foreign keys
- Primary/composite key uniqueness (`check_unique_key`)
- Non-empty partitions (every day mandatory for `silver_fx_rates_daily` via LOCF)
- SCD Type 2 interval integrity (`check_scd2_no_overlaps`) on `silver_employees_scd2`
- Zero NULL `amount_eur` after FX conversion (`check_zero_null_eur`)
- Soft quarantine ratio threshold warnings (`check_quarantine_ratio`)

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

from dq.checks import (
    check_expected_schema,
    check_non_empty_partition,
    check_quarantine_ratio,
    check_scd2_no_overlaps,
    check_unique_key,
    check_zero_null_eur,
)
from dq.framework import (
    DQCheckResult,
    _parse_batch_date,
    check_not_null,
    enforce_dq_gate,
    write_audit_results,
)
from spark_jobs.common.spark_session import get_lakehouse_root, get_spark_session, join_path


@dataclass(frozen=True)
class SilverTableSpec:
    """Validation specification for a single Silver Delta table."""

    table_name: str
    required_columns: tuple[str, ...]
    not_null_columns: tuple[str, ...]
    unique_key: tuple[str, ...]
    is_daily: bool
    partition_mode: str  # "mandatory" | "optional"
    quarantine_table: str | None = None
    eur_columns: tuple[str, ...] = ()
    check_scd2: bool = False
    max_quarantine_ratio: float = 0.08


SILVER_TABLE_SPECS: tuple[SilverTableSpec, ...] = (
    SilverTableSpec(
        table_name="silver_clients",
        required_columns=("client_id", "client_name", "tier"),
        not_null_columns=("client_id",),
        unique_key=("client_id",),
        is_daily=False,
        partition_mode="mandatory",
        quarantine_table="clients",
    ),
    SilverTableSpec(
        table_name="silver_projects",
        required_columns=("project_id", "client_id", "budget_eur", "status"),
        not_null_columns=("project_id", "client_id"),
        unique_key=("project_id",),
        is_daily=False,
        partition_mode="mandatory",
    ),
    SilverTableSpec(
        table_name="silver_employees_scd2",
        required_columns=(
            "emp_id",
            "department",
            "role",
            "hourly_rate_eur",
            "is_active",
            "valid_from",
            "valid_to",
            "is_current",
        ),
        not_null_columns=("emp_id", "valid_from"),
        unique_key=("emp_id", "valid_from"),
        is_daily=False,
        partition_mode="mandatory",
        check_scd2=True,
    ),
    SilverTableSpec(
        table_name="silver_fx_rates_daily",
        required_columns=("rate_date", "currency_from", "currency_to", "rate"),
        not_null_columns=("rate_date", "currency_from", "currency_to", "rate"),
        unique_key=("rate_date", "currency_from", "currency_to"),
        is_daily=True,
        partition_mode="mandatory",
    ),
    SilverTableSpec(
        table_name="silver_timesheets",
        required_columns=("ts_id", "emp_id", "project_id", "work_date", "hours"),
        not_null_columns=("ts_id", "emp_id", "project_id"),
        unique_key=("ts_id",),
        is_daily=True,
        partition_mode="mandatory",
        quarantine_table="timesheets",
    ),
    SilverTableSpec(
        table_name="silver_invoices",
        required_columns=(
            "inv_id",
            "client_id",
            "project_id",
            "amount",
            "currency",
            "issued_date",
            "amount_eur",
            "is_credit_note",
            "net_amount_eur",
        ),
        not_null_columns=("inv_id", "project_id", "issued_date"),
        unique_key=("inv_id",),
        is_daily=True,
        partition_mode="mandatory",
        quarantine_table="invoices",
        eur_columns=("amount_eur", "net_amount_eur"),
    ),
    SilverTableSpec(
        table_name="silver_expenses",
        required_columns=(
            "exp_id",
            "department",
            "category",
            "amount",
            "currency",
            "expense_date",
            "amount_eur",
        ),
        not_null_columns=("exp_id",),
        unique_key=("exp_id",),
        is_daily=True,
        partition_mode="mandatory",
        quarantine_table="expenses",
        eur_columns=("amount_eur",),
    ),
    SilverTableSpec(
        table_name="silver_crm_events",
        required_columns=("event_id", "client_id", "event_type", "client_tier"),
        not_null_columns=("event_id", "client_id"),
        unique_key=("event_id",),
        is_daily=True,
        partition_mode="mandatory",
        quarantine_table="crm_events",
    ),
    SilverTableSpec(
        table_name="silver_survey_responses",
        required_columns=("survey_id", "emp_id", "enps_score", "enps_category"),
        not_null_columns=("survey_id", "emp_id"),
        unique_key=("survey_id",),
        is_daily=True,
        partition_mode="optional",
    ),
    SilverTableSpec(
        table_name="silver_survey_answers",
        required_columns=(
            "survey_id",
            "question_id",
            "dimension",
            "numeric_score",
            "has_written_comment",
        ),
        not_null_columns=("survey_id", "question_id"),
        unique_key=("survey_id", "question_id"),
        is_daily=True,
        partition_mode="optional",
        quarantine_table="survey_answers",
    ),
)


def _count_quarantined_rows(
    spark: SparkSession,
    lakehouse_root: str,
    quarantine_table: str,
    batch_date: str,
) -> int:
    quarantine_path = join_path(lakehouse_root, "silver_quarantine", quarantine_table)
    if not DeltaTable.isDeltaTable(spark, quarantine_path):
        return 0
    q_df = spark.read.format("delta").load(quarantine_path)
    if "_batch_date" in q_df.columns:
        q_df = q_df.filter(F.to_date(F.col("_batch_date")) == F.to_date(F.lit(batch_date)))
    return q_df.count()


def validate_silver_table(
    spark: SparkSession,
    spec: SilverTableSpec,
    *,
    batch_date: str,
    lakehouse_root: str,
    run_id: str,
) -> list[DQCheckResult]:
    """Run Silver DQ checks for a single table spec."""
    parsed_date = _parse_batch_date(batch_date)
    table_path = join_path(lakehouse_root, "silver", spec.table_name)

    if not DeltaTable.isDeltaTable(spark, table_path):
        allow_missing = spec.partition_mode == "optional"
        return [
            DQCheckResult(
                run_id=run_id,
                batch_date=parsed_date,
                layer="silver",
                table_name=spec.table_name,
                check_name="table_exists",
                severity="ERROR",
                status="PASS" if allow_missing else "FAIL",
                failed_count=0 if allow_missing else 1,
                total_count=0,
                checked_at=datetime.now(timezone.utc),
            )
        ]

    full_df = spark.read.format("delta").load(table_path)
    results: list[DQCheckResult] = [
        check_expected_schema(
            full_df,
            spec.required_columns,
            run_id=run_id,
            batch_date=parsed_date,
            layer="silver",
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
                layer="silver",
                table_name=spec.table_name,
                allow_weekends_empty=False,
                severity="ERROR",
            )
        )

    for col_name in spec.not_null_columns:
        if col_name in target_df.columns:
            results.append(
                check_not_null(
                    target_df,
                    col_name,
                    run_id=run_id,
                    batch_date=parsed_date,
                    layer="silver",
                    table_name=spec.table_name,
                    severity="ERROR",
                )
            )

    results.append(
        check_unique_key(
            target_df,
            spec.unique_key,
            run_id=run_id,
            batch_date=parsed_date,
            layer="silver",
            table_name=spec.table_name,
            severity="ERROR",
        )
    )

    if spec.check_scd2 and {"emp_id", "valid_from", "valid_to"}.issubset(target_df.columns):
        results.append(
            check_scd2_no_overlaps(
                target_df,
                run_id=run_id,
                batch_date=parsed_date,
                layer="silver",
                table_name=spec.table_name,
                closed_intervals=False,
                severity="ERROR",
            )
        )

    for eur_col in spec.eur_columns:
        if eur_col in target_df.columns:
            results.append(
                check_zero_null_eur(
                    target_df,
                    eur_col,
                    run_id=run_id,
                    batch_date=parsed_date,
                    layer="silver",
                    table_name=spec.table_name,
                    severity="ERROR",
                )
            )

    if spec.quarantine_table is not None:
        valid_count = target_df.count()
        quarantined_count = _count_quarantined_rows(
            spark, lakehouse_root, spec.quarantine_table, parsed_date.isoformat()
        )
        results.append(
            check_quarantine_ratio(
                valid_count,
                quarantined_count,
                max_ratio=spec.max_quarantine_ratio,
                run_id=run_id,
                batch_date=parsed_date,
                layer="silver",
                table_name=spec.table_name,
                severity="WARN",
            )
        )

    return results


def run_silver_gate(
    spark: SparkSession,
    batch_date: str,
    lakehouse_root: str | None = None,
    run_id: str | None = None,
    table_names: Sequence[str] | None = None,
) -> list[DQCheckResult]:
    """Execute Silver DQ checks, persist audit records, and enforce hard gate."""
    resolved_lakehouse = get_lakehouse_root(lakehouse_root)
    resolved_run_id = run_id or f"silver-dq-{batch_date}-{uuid.uuid4().hex[:8]}"
    audit_path = join_path(resolved_lakehouse, "dq", "dq_audit_results")

    selected_specs = (
        [s for s in SILVER_TABLE_SPECS if s.table_name in set(table_names)]
        if table_names is not None
        else list(SILVER_TABLE_SPECS)
    )

    results: list[DQCheckResult] = []
    for spec in selected_specs:
        results.extend(
            validate_silver_table(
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
    parser = argparse.ArgumentParser(description="Run Silver Data Quality gate.")
    parser.add_argument("--batch-date", required=True, help="Logical batch date (YYYY-MM-DD).")
    parser.add_argument("--lakehouse-root", default=None, help="Override Lakehouse root path.")
    parser.add_argument("--run-id", default=None, help="Orchestrator run identifier.")
    parser.add_argument(
        "--tables",
        nargs="*",
        default=None,
        help="Optional subset of Silver tables to validate (default: all Silver tables).",
    )
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    spark = get_spark_session("dq-silver-gate")
    try:
        results = run_silver_gate(
            spark,
            batch_date=args.batch_date,
            lakehouse_root=args.lakehouse_root,
            run_id=args.run_id,
            table_names=args.tables,
        )
        print(
            f"Silver DQ gate PASSED for batch_date={args.batch_date} ({len(results)} checks run)."
        )
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
