"""Gold layer Data Quality gate runner.

Validates all 5 Gold Delta tables for a logical `batch_date`:
- Delta table existence (`gold_employee_churn_features` is optional before `2026-01-17`)
- Expected contract + Gold metadata schema (`_as_of_date`, `_run_id`, `_gold_updated_at`)
- Non-null grain columns and grain key uniqueness (`check_unique_key`)
- Hard KPI & reconciliation rules (`ERROR` — fail the gate):
  - `gold_hr_enps_analytics`: `enps_score` in [-100, 100], attrition rates in [0, 100]
  - `gold_employee_churn_features`: `compa_ratio > 0`, `churned_within_quarter` in {0, 1}
  - `gold_client_engagement`: sum(`event_count`) == `silver_crm_events` row count (<= `batch_date`)
  - `gold_department_finance`: sum(`expense_count`) == `silver_expenses` row count (<= `batch_date`)
- Soft sanity warnings (`WARN` — log only):
  - `gold_department_finance`: `billable_utilization_pct > 100`
  - `gold_project_profitability`: `gross_margin_pct < -100`

Persists check results idempotently to `<lakehouse_root>/dq/dq_audit_results` and
raises `DQGateFailedError` if any ERROR check fails.
"""

from __future__ import annotations

import argparse
import uuid
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import date, datetime, timezone

from delta.tables import DeltaTable
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from dq.checks import check_expected_schema, check_unique_key
from dq.framework import (
    DQCheckResult,
    _parse_batch_date,
    check_not_null,
    enforce_dq_gate,
    write_audit_results,
)
from spark_jobs.common.spark_session import get_lakehouse_root, get_spark_session, join_path

GOLD_METADATA_COLUMNS: tuple[str, ...] = ("_as_of_date", "_run_id", "_gold_updated_at")
CHURN_SNAPSHOT_DATE = date(2026, 1, 17)


@dataclass(frozen=True)
class SilverCountReconciliation:
    """Reconcile a Gold summed count column against a Silver table row count."""

    gold_sum_column: str
    silver_table: str
    silver_date_column: str


@dataclass(frozen=True)
class GoldTableSpec:
    """Validation specification for a single Gold Delta mart."""

    table_name: str
    contract_columns: tuple[str, ...]
    unique_key: tuple[str, ...]
    available_from: date | None = None
    range_checks: tuple[tuple[str, float, float], ...] = ()
    positive_columns: tuple[str, ...] = ()
    binary_columns: tuple[str, ...] = ()
    reconciliation: SilverCountReconciliation | None = None
    warn_gt_checks: tuple[tuple[str, float, str], ...] = ()
    warn_lt_checks: tuple[tuple[str, float, str], ...] = ()

    @property
    def expected_columns(self) -> tuple[str, ...]:
        return (*self.contract_columns, *GOLD_METADATA_COLUMNS)


GOLD_TABLE_SPECS: tuple[GoldTableSpec, ...] = (
    GoldTableSpec(
        table_name="gold_project_profitability",
        contract_columns=(
            "project_id",
            "year_month",
            "client_id",
            "budget_eur",
            "invoiced_revenue_eur",
            "credit_notes_eur",
            "net_revenue_eur",
            "billable_hours",
            "labor_cost_eur",
            "gross_margin_eur",
            "gross_margin_pct",
            "labor_cost_to_date_eur",
            "budget_utilization_pct",
            "unrated_hours",
        ),
        unique_key=("project_id", "year_month"),
        warn_lt_checks=(("gross_margin_pct", -100.0, "gross_margin_pct_below_minus_100"),),
    ),
    GoldTableSpec(
        table_name="gold_department_finance",
        contract_columns=(
            "department",
            "category",
            "year_month",
            "total_expense_eur",
            "expense_count",
            "headcount",
            "billable_hours",
            "available_hours",
            "billable_utilization_pct",
        ),
        unique_key=("department", "category", "year_month"),
        reconciliation=SilverCountReconciliation(
            gold_sum_column="expense_count",
            silver_table="silver_expenses",
            silver_date_column="expense_date",
        ),
        warn_gt_checks=(("billable_utilization_pct", 100.0, "billable_utilization_above_100"),),
    ),
    GoldTableSpec(
        table_name="gold_client_engagement",
        contract_columns=(
            "client_id",
            "client_tier",
            "event_type",
            "event_date",
            "event_count",
            "avg_api_latency_ms",
            "critical_ticket_count",
            "pipeline_arr_delta_eur",
        ),
        unique_key=("client_id", "client_tier", "event_type", "event_date"),
        reconciliation=SilverCountReconciliation(
            gold_sum_column="event_count",
            silver_table="silver_crm_events",
            silver_date_column="event_date",
        ),
    ),
    GoldTableSpec(
        table_name="gold_hr_enps_analytics",
        contract_columns=(
            "department",
            "seniority_level",
            "work_mode",
            "survey_wave",
            "respondent_count",
            "promoter_count",
            "passive_count",
            "detractor_count",
            "enps_score",
            "avg_q02",
            "avg_q03",
            "avg_q04",
            "avg_q05",
            "avg_q06",
            "avg_q07",
            "avg_q08",
            "avg_q09",
            "avg_q10",
            "headcount",
            "voluntary_leavers",
            "involuntary_leavers",
            "voluntary_attrition_rate",
            "involuntary_attrition_rate",
        ),
        unique_key=("department", "seniority_level", "work_mode", "survey_wave"),
        range_checks=(
            ("enps_score", -100.0, 100.0),
            ("voluntary_attrition_rate", 0.0, 100.0),
            ("involuntary_attrition_rate", 0.0, 100.0),
        ),
    ),
    GoldTableSpec(
        table_name="gold_employee_churn_features",
        contract_columns=(
            "emp_id",
            "snapshot_date",
            "department",
            "seniority_level",
            "work_mode",
            "distance_km",
            "manager_id",
            "hourly_rate_eur",
            "compa_ratio",
            "tenure_years",
            "months_since_promotion",
            "avg_daily_hours",
            "weekend_work_days",
            "has_survey_response",
            "enps_score",
            "q02",
            "q03",
            "q04",
            "q05",
            "q06",
            "q07",
            "q08",
            "q09",
            "q10",
            "churned_within_quarter",
            "label_complete",
        ),
        unique_key=("emp_id",),
        available_from=CHURN_SNAPSHOT_DATE,
        positive_columns=("compa_ratio",),
        binary_columns=("churned_within_quarter",),
    ),
)


def _make_result(
    *,
    run_id: str,
    batch_date: date,
    table_name: str,
    check_name: str,
    severity: str,
    failed_count: int,
    total_count: int,
) -> DQCheckResult:
    normalized = severity.upper()
    if failed_count == 0:
        status = "PASS"
    elif normalized == "WARN":
        status = "WARN"
    else:
        status = "FAIL"
    return DQCheckResult(
        run_id=run_id,
        batch_date=batch_date,
        layer="gold",
        table_name=table_name,
        check_name=check_name,
        severity=normalized,
        status=status,
        failed_count=failed_count,
        total_count=total_count,
        checked_at=datetime.now(timezone.utc),
    )


def _check_numeric_range(
    df: DataFrame,
    column_name: str,
    min_value: float,
    max_value: float,
    *,
    run_id: str,
    batch_date: date,
    table_name: str,
    severity: str = "ERROR",
) -> DQCheckResult:
    total_count = df.count()
    if column_name not in df.columns:
        failed_count = max(total_count, 1)
    else:
        failed_count = df.filter(
            F.col(column_name).isNotNull()
            & ((F.col(column_name) < F.lit(min_value)) | (F.col(column_name) > F.lit(max_value)))
        ).count()
    return _make_result(
        run_id=run_id,
        batch_date=batch_date,
        table_name=table_name,
        check_name=f"range_{column_name}",
        severity=severity,
        failed_count=failed_count,
        total_count=total_count,
    )


def _check_positive(
    df: DataFrame,
    column_name: str,
    *,
    run_id: str,
    batch_date: date,
    table_name: str,
    severity: str = "ERROR",
) -> DQCheckResult:
    total_count = df.count()
    if column_name not in df.columns:
        failed_count = max(total_count, 1)
    else:
        failed_count = df.filter(
            F.col(column_name).isNull() | (F.col(column_name) <= F.lit(0))
        ).count()
    return _make_result(
        run_id=run_id,
        batch_date=batch_date,
        table_name=table_name,
        check_name=f"positive_{column_name}",
        severity=severity,
        failed_count=failed_count,
        total_count=total_count,
    )


def _check_binary_flag(
    df: DataFrame,
    column_name: str,
    *,
    run_id: str,
    batch_date: date,
    table_name: str,
    severity: str = "ERROR",
) -> DQCheckResult:
    total_count = df.count()
    if column_name not in df.columns:
        failed_count = max(total_count, 1)
    else:
        failed_count = df.filter(
            F.col(column_name).isNull() | (~F.col(column_name).isin(0, 1))
        ).count()
    return _make_result(
        run_id=run_id,
        batch_date=batch_date,
        table_name=table_name,
        check_name=f"binary_{column_name}",
        severity=severity,
        failed_count=failed_count,
        total_count=total_count,
    )


def _check_threshold(
    df: DataFrame,
    column_name: str,
    *,
    op: str,
    threshold: float,
    check_name: str,
    run_id: str,
    batch_date: date,
    table_name: str,
    severity: str = "WARN",
) -> DQCheckResult:
    total_count = df.count()
    if column_name not in df.columns:
        failed_count = 0
    else:
        cond = (
            F.col(column_name) > F.lit(threshold)
            if op == "gt"
            else F.col(column_name) < F.lit(threshold)
        )
        failed_count = df.filter(F.col(column_name).isNotNull() & cond).count()
    return _make_result(
        run_id=run_id,
        batch_date=batch_date,
        table_name=table_name,
        check_name=check_name,
        severity=severity,
        failed_count=failed_count,
        total_count=total_count,
    )


def _check_silver_reconciliation(
    spark: SparkSession,
    gold_df: DataFrame,
    spec: SilverCountReconciliation,
    *,
    lakehouse_root: str,
    run_id: str,
    batch_date: date,
    table_name: str,
) -> DQCheckResult | None:
    silver_path = join_path(lakehouse_root, "silver", spec.silver_table)
    if not DeltaTable.isDeltaTable(spark, silver_path):
        return None

    silver_df = spark.read.format("delta").load(silver_path)
    date_col = (
        spec.silver_date_column
        if spec.silver_date_column in silver_df.columns
        else ("_batch_date" if "_batch_date" in silver_df.columns else None)
    )
    if date_col is not None:
        silver_df = silver_df.filter(F.to_date(F.col(date_col)) <= F.lit(batch_date))

    silver_count = silver_df.count()
    if spec.gold_sum_column in gold_df.columns:
        row = gold_df.agg(F.coalesce(F.sum(F.col(spec.gold_sum_column)), F.lit(0))).first()
        gold_sum = int(row[0]) if row is not None else 0
    else:
        gold_sum = -1

    failed_count = abs(gold_sum - silver_count)
    return _make_result(
        run_id=run_id,
        batch_date=batch_date,
        table_name=table_name,
        check_name=f"reconcile_{spec.gold_sum_column}_with_{spec.silver_table}",
        severity="ERROR",
        failed_count=failed_count,
        total_count=max(silver_count, gold_sum, 0),
    )


def validate_gold_table(
    spark: SparkSession,
    spec: GoldTableSpec,
    *,
    batch_date: str,
    lakehouse_root: str,
    run_id: str,
) -> list[DQCheckResult]:
    """Run Gold DQ checks for a single mart specification."""
    parsed_date = _parse_batch_date(batch_date)
    table_path = join_path(lakehouse_root, "gold", spec.table_name)

    if not DeltaTable.isDeltaTable(spark, table_path):
        allow_missing = spec.available_from is not None and parsed_date < spec.available_from
        return [
            _make_result(
                run_id=run_id,
                batch_date=parsed_date,
                table_name=spec.table_name,
                check_name="table_exists",
                severity="ERROR",
                failed_count=0 if allow_missing else 1,
                total_count=0,
            )
        ]

    gold_df = spark.read.format("delta").load(table_path)
    results: list[DQCheckResult] = [
        check_expected_schema(
            gold_df,
            spec.expected_columns,
            run_id=run_id,
            batch_date=parsed_date,
            layer="gold",
            table_name=spec.table_name,
            severity="ERROR",
        )
    ]

    for key_col in spec.unique_key:
        if key_col in gold_df.columns:
            results.append(
                check_not_null(
                    gold_df,
                    key_col,
                    run_id=run_id,
                    batch_date=parsed_date,
                    layer="gold",
                    table_name=spec.table_name,
                    severity="ERROR",
                )
            )

    results.append(
        check_unique_key(
            gold_df,
            spec.unique_key,
            run_id=run_id,
            batch_date=parsed_date,
            layer="gold",
            table_name=spec.table_name,
            severity="ERROR",
        )
    )

    for col_name, min_val, max_val in spec.range_checks:
        results.append(
            _check_numeric_range(
                gold_df,
                col_name,
                min_val,
                max_val,
                run_id=run_id,
                batch_date=parsed_date,
                table_name=spec.table_name,
                severity="ERROR",
            )
        )

    for col_name in spec.positive_columns:
        results.append(
            _check_positive(
                gold_df,
                col_name,
                run_id=run_id,
                batch_date=parsed_date,
                table_name=spec.table_name,
                severity="ERROR",
            )
        )

    for col_name in spec.binary_columns:
        results.append(
            _check_binary_flag(
                gold_df,
                col_name,
                run_id=run_id,
                batch_date=parsed_date,
                table_name=spec.table_name,
                severity="ERROR",
            )
        )

    if spec.reconciliation is not None:
        reconcile_res = _check_silver_reconciliation(
            spark,
            gold_df,
            spec.reconciliation,
            lakehouse_root=lakehouse_root,
            run_id=run_id,
            batch_date=parsed_date,
            table_name=spec.table_name,
        )
        if reconcile_res is not None:
            results.append(reconcile_res)

    for col_name, threshold, check_name in spec.warn_gt_checks:
        results.append(
            _check_threshold(
                gold_df,
                col_name,
                op="gt",
                threshold=threshold,
                check_name=check_name,
                run_id=run_id,
                batch_date=parsed_date,
                table_name=spec.table_name,
                severity="WARN",
            )
        )

    for col_name, threshold, check_name in spec.warn_lt_checks:
        results.append(
            _check_threshold(
                gold_df,
                col_name,
                op="lt",
                threshold=threshold,
                check_name=check_name,
                run_id=run_id,
                batch_date=parsed_date,
                table_name=spec.table_name,
                severity="WARN",
            )
        )

    return results


def run_gold_gate(
    spark: SparkSession,
    batch_date: str,
    lakehouse_root: str | None = None,
    run_id: str | None = None,
    table_names: Sequence[str] | None = None,
) -> list[DQCheckResult]:
    """Execute Gold DQ checks, persist audit records, and enforce hard gate."""
    resolved_lakehouse = get_lakehouse_root(lakehouse_root)
    resolved_run_id = run_id or f"gold-dq-{batch_date}-{uuid.uuid4().hex[:8]}"
    audit_path = join_path(resolved_lakehouse, "dq", "dq_audit_results")

    selected_specs = (
        [s for s in GOLD_TABLE_SPECS if s.table_name in set(table_names)]
        if table_names is not None
        else list(GOLD_TABLE_SPECS)
    )

    results: list[DQCheckResult] = []
    for spec in selected_specs:
        results.extend(
            validate_gold_table(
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
    parser = argparse.ArgumentParser(description="Run Gold Data Quality gate.")
    parser.add_argument("--batch-date", required=True, help="Logical batch date (YYYY-MM-DD).")
    parser.add_argument("--lakehouse-root", default=None, help="Override Lakehouse root path.")
    parser.add_argument("--run-id", default=None, help="Orchestrator run identifier.")
    parser.add_argument(
        "--tables",
        nargs="*",
        default=None,
        help="Optional subset of Gold tables to validate (default: all Gold tables).",
    )
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    spark = get_spark_session("dq-gold-gate")
    try:
        results = run_gold_gate(
            spark,
            batch_date=args.batch_date,
            lakehouse_root=args.lakehouse_root,
            run_id=args.run_id,
            table_names=args.tables,
        )
        print(f"Gold DQ gate PASSED for batch_date={args.batch_date} ({len(results)} checks run).")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
