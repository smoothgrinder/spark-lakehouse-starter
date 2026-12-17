"""Unit and integration tests for Gold DQ gate and Gold DAG wiring."""

from __future__ import annotations

import ast
from datetime import date, datetime, timezone
from pathlib import Path

import pytest
from pyspark.sql.types import (
    BooleanType,
    DateType,
    DoubleType,
    IntegerType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

from dq.framework import DQ_AUDIT_SCHEMA, DQGateFailedError
from dq.gold_gate import run_gold_gate
from spark_jobs.common.spark_session import join_path


def _seed_gold_and_silver_tables(
    spark,
    lakehouse_root: Path,
    batch_date: str,
    *,
    include_churn: bool = False,
    duplicate_project_key: bool = False,
    gross_margin_pct: float = 25.0,
    billable_utilization_pct: float = 80.0,
    gold_expense_count: int = 3,
    silver_expense_count: int = 3,
    gold_event_count: int = 5,
    silver_event_count: int = 5,
    enps_score: float = -20.0,
    voluntary_attrition_rate: float = 5.0,
    compa_ratio: float = 1.05,
    churned_within_quarter: int = 0,
    table_names: tuple[str, ...] | None = None,
) -> None:
    bd = date.fromisoformat(batch_date)
    ts = datetime(2026, 1, 14, 12, 0, 0, tzinfo=timezone.utc)
    run_id = "seed-gold"

    silver_payloads: dict[str, tuple[StructType, list[tuple]]] = {
        "silver_expenses": (
            StructType(
                [
                    StructField("exp_id", StringType(), True),
                    StructField("expense_date", DateType(), True),
                    StructField("_batch_date", DateType(), True),
                ]
            ),
            [(f"EXP-{i}", bd, bd) for i in range(silver_expense_count)],
        ),
        "silver_crm_events": (
            StructType(
                [
                    StructField("event_id", StringType(), True),
                    StructField("event_date", DateType(), True),
                    StructField("_batch_date", DateType(), True),
                ]
            ),
            [(f"EVT-{i}", bd, bd) for i in range(silver_event_count)],
        ),
    }

    for tbl, (schema, rows) in silver_payloads.items():
        df = spark.createDataFrame(rows, schema=schema)
        df.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(
            join_path(str(lakehouse_root), "silver", tbl)
        )

    proj_rows = [
        (
            "PRJ_0001",
            "2026-01",
            "CLI_0001",
            50000.0,
            10000.0,
            -500.0,
            9500.0,
            100.0,
            7125.0,
            2375.0,
            gross_margin_pct,
            7125.0,
            14.25,
            0.0,
            bd,
            run_id,
            ts,
        )
    ]
    if duplicate_project_key:
        proj_rows.append(proj_rows[0])

    gold_payloads: dict[str, tuple[StructType, list[tuple]]] = {
        "gold_project_profitability": (
            StructType(
                [
                    StructField("project_id", StringType(), True),
                    StructField("year_month", StringType(), True),
                    StructField("client_id", StringType(), True),
                    StructField("budget_eur", DoubleType(), True),
                    StructField("invoiced_revenue_eur", DoubleType(), True),
                    StructField("credit_notes_eur", DoubleType(), True),
                    StructField("net_revenue_eur", DoubleType(), True),
                    StructField("billable_hours", DoubleType(), True),
                    StructField("labor_cost_eur", DoubleType(), True),
                    StructField("gross_margin_eur", DoubleType(), True),
                    StructField("gross_margin_pct", DoubleType(), True),
                    StructField("labor_cost_to_date_eur", DoubleType(), True),
                    StructField("budget_utilization_pct", DoubleType(), True),
                    StructField("unrated_hours", DoubleType(), True),
                    StructField("_as_of_date", DateType(), True),
                    StructField("_run_id", StringType(), True),
                    StructField("_gold_updated_at", TimestampType(), True),
                ]
            ),
            proj_rows,
        ),
        "gold_department_finance": (
            StructType(
                [
                    StructField("department", StringType(), True),
                    StructField("category", StringType(), True),
                    StructField("year_month", StringType(), True),
                    StructField("total_expense_eur", DoubleType(), True),
                    StructField("expense_count", IntegerType(), True),
                    StructField("headcount", IntegerType(), True),
                    StructField("billable_hours", DoubleType(), True),
                    StructField("available_hours", DoubleType(), True),
                    StructField("billable_utilization_pct", DoubleType(), True),
                    StructField("_as_of_date", DateType(), True),
                    StructField("_run_id", StringType(), True),
                    StructField("_gold_updated_at", TimestampType(), True),
                ]
            ),
            [
                (
                    "Data",
                    "Hardware",
                    "2026-01",
                    300.0,
                    gold_expense_count,
                    10,
                    640.0,
                    800.0,
                    billable_utilization_pct,
                    bd,
                    run_id,
                    ts,
                )
            ],
        ),
        "gold_client_engagement": (
            StructType(
                [
                    StructField("client_id", StringType(), True),
                    StructField("client_tier", StringType(), True),
                    StructField("event_type", StringType(), True),
                    StructField("event_date", DateType(), True),
                    StructField("event_count", IntegerType(), True),
                    StructField("avg_api_latency_ms", DoubleType(), True),
                    StructField("critical_ticket_count", IntegerType(), True),
                    StructField("pipeline_arr_delta_eur", DoubleType(), True),
                    StructField("_as_of_date", DateType(), True),
                    StructField("_run_id", StringType(), True),
                    StructField("_gold_updated_at", TimestampType(), True),
                ]
            ),
            [("CLI_0001", "Gold", "api_call", bd, gold_event_count, 42.5, 0, 0.0, bd, run_id, ts)],
        ),
        "gold_hr_enps_analytics": (
            StructType(
                [
                    StructField("department", StringType(), True),
                    StructField("seniority_level", StringType(), True),
                    StructField("work_mode", StringType(), True),
                    StructField("survey_wave", IntegerType(), True),
                    StructField("respondent_count", IntegerType(), True),
                    StructField("promoter_count", IntegerType(), True),
                    StructField("passive_count", IntegerType(), True),
                    StructField("detractor_count", IntegerType(), True),
                    StructField("enps_score", DoubleType(), True),
                    StructField("avg_q02", DoubleType(), True),
                    StructField("avg_q03", DoubleType(), True),
                    StructField("avg_q04", DoubleType(), True),
                    StructField("avg_q05", DoubleType(), True),
                    StructField("avg_q06", DoubleType(), True),
                    StructField("avg_q07", DoubleType(), True),
                    StructField("avg_q08", DoubleType(), True),
                    StructField("avg_q09", DoubleType(), True),
                    StructField("avg_q10", DoubleType(), True),
                    StructField("headcount", IntegerType(), True),
                    StructField("voluntary_leavers", IntegerType(), True),
                    StructField("involuntary_leavers", IntegerType(), True),
                    StructField("voluntary_attrition_rate", DoubleType(), True),
                    StructField("involuntary_attrition_rate", DoubleType(), True),
                    StructField("_as_of_date", DateType(), True),
                    StructField("_run_id", StringType(), True),
                    StructField("_gold_updated_at", TimestampType(), True),
                ]
            ),
            [
                (
                    "Data",
                    "Senior",
                    "Remote",
                    1,
                    10,
                    2,
                    4,
                    4,
                    enps_score,
                    3.5,
                    3.6,
                    3.7,
                    3.8,
                    3.9,
                    4.0,
                    3.4,
                    3.3,
                    3.2,
                    20,
                    1,
                    0,
                    voluntary_attrition_rate,
                    0.0,
                    bd,
                    run_id,
                    ts,
                )
            ],
        ),
    }

    if include_churn:
        gold_payloads["gold_employee_churn_features"] = (
            StructType(
                [
                    StructField("emp_id", StringType(), True),
                    StructField("snapshot_date", DateType(), True),
                    StructField("department", StringType(), True),
                    StructField("seniority_level", StringType(), True),
                    StructField("work_mode", StringType(), True),
                    StructField("distance_km", DoubleType(), True),
                    StructField("manager_id", StringType(), True),
                    StructField("hourly_rate_eur", DoubleType(), True),
                    StructField("compa_ratio", DoubleType(), True),
                    StructField("tenure_years", DoubleType(), True),
                    StructField("months_since_promotion", DoubleType(), True),
                    StructField("avg_daily_hours", DoubleType(), True),
                    StructField("weekend_work_days", IntegerType(), True),
                    StructField("has_survey_response", BooleanType(), True),
                    StructField("enps_score", IntegerType(), True),
                    StructField("q02", IntegerType(), True),
                    StructField("q03", IntegerType(), True),
                    StructField("q04", IntegerType(), True),
                    StructField("q05", IntegerType(), True),
                    StructField("q06", IntegerType(), True),
                    StructField("q07", IntegerType(), True),
                    StructField("q08", IntegerType(), True),
                    StructField("q09", IntegerType(), True),
                    StructField("q10", IntegerType(), True),
                    StructField("churned_within_quarter", IntegerType(), True),
                    StructField("label_complete", BooleanType(), True),
                    StructField("_as_of_date", DateType(), True),
                    StructField("_run_id", StringType(), True),
                    StructField("_gold_updated_at", TimestampType(), True),
                ]
            ),
            [
                (
                    "EMP_0001",
                    date(2026, 1, 17),
                    "Data",
                    "Senior",
                    "Remote",
                    12.5,
                    "EMP_0000",
                    65.0,
                    compa_ratio,
                    2.5,
                    6.0,
                    7.8,
                    0,
                    True,
                    8,
                    4,
                    4,
                    3,
                    4,
                    4,
                    4,
                    3,
                    4,
                    4,
                    churned_within_quarter,
                    False,
                    bd,
                    run_id,
                    ts,
                )
            ],
        )

    selected = set(table_names) if table_names is not None else set(gold_payloads)
    for tbl, (schema, rows) in gold_payloads.items():
        if tbl not in selected:
            continue
        df = spark.createDataFrame(rows, schema=schema)
        df.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(
            join_path(str(lakehouse_root), "gold", tbl)
        )


def test_run_gold_gate_pre_snapshot_passes_and_is_idempotent(spark, tmp_path: Path) -> None:
    lakehouse_root = tmp_path / "lakehouse"
    _seed_gold_and_silver_tables(spark, lakehouse_root, "2026-01-14", include_churn=False)

    res1 = run_gold_gate(
        spark,
        batch_date="2026-01-14",
        lakehouse_root=str(lakehouse_root),
        run_id="gold-run-1",
    )
    res2 = run_gold_gate(
        spark,
        batch_date="2026-01-14",
        lakehouse_root=str(lakehouse_root),
        run_id="gold-run-2",
    )

    audit_df = spark.read.format("delta").load(
        join_path(str(lakehouse_root), "dq", "dq_audit_results")
    )
    assert audit_df.schema.names == DQ_AUDIT_SCHEMA.names
    assert audit_df.count() == len(res1) == len(res2)
    assert audit_df.filter("status != 'PASS'").count() == 0
    assert {r["run_id"] for r in audit_df.select("run_id").distinct().collect()} == {"gold-run-2"}


def test_run_gold_gate_requires_churn_from_snapshot_date(spark, tmp_path: Path) -> None:
    lakehouse_root = tmp_path / "lakehouse"
    _seed_gold_and_silver_tables(spark, lakehouse_root, "2026-01-17", include_churn=False)

    with pytest.raises(DQGateFailedError, match="gold_employee_churn_features.table_exists"):
        run_gold_gate(
            spark,
            batch_date="2026-01-17",
            lakehouse_root=str(lakehouse_root),
            run_id="gold-missing-churn",
        )

    _seed_gold_and_silver_tables(spark, lakehouse_root, "2026-01-17", include_churn=True)
    results = run_gold_gate(
        spark,
        batch_date="2026-01-17",
        lakehouse_root=str(lakehouse_root),
        run_id="gold-with-churn",
    )
    assert all(r.status == "PASS" for r in results)


def test_run_gold_gate_fails_on_error_rules_and_warns_on_bounds(spark, tmp_path: Path) -> None:
    lakehouse_root = tmp_path / "lakehouse"
    _seed_gold_and_silver_tables(
        spark,
        lakehouse_root,
        "2026-01-17",
        include_churn=True,
        duplicate_project_key=True,
        gross_margin_pct=-150.0,
        billable_utilization_pct=120.0,
        gold_expense_count=2,
        silver_expense_count=3,
        gold_event_count=4,
        silver_event_count=5,
        enps_score=110.0,
        voluntary_attrition_rate=105.0,
        compa_ratio=0.0,
        churned_within_quarter=2,
    )

    with pytest.raises(DQGateFailedError) as exc_info:
        run_gold_gate(
            spark,
            batch_date="2026-01-17",
            lakehouse_root=str(lakehouse_root),
            run_id="gold-fail-1",
        )

    msg = str(exc_info.value)
    assert "gold_project_profitability.unique_project_id_year_month" in msg
    assert "gold_department_finance.reconcile_expense_count_with_silver_expenses" in msg
    assert "gold_client_engagement.reconcile_event_count_with_silver_crm_events" in msg
    assert "gold_hr_enps_analytics.range_enps_score" in msg
    assert "gold_hr_enps_analytics.range_voluntary_attrition_rate" in msg
    assert "gold_employee_churn_features.positive_compa_ratio" in msg
    assert "gold_employee_churn_features.binary_churned_within_quarter" in msg

    audit_df = spark.read.format("delta").load(
        join_path(str(lakehouse_root), "dq", "dq_audit_results")
    )
    warn_checks = {
        (r["table_name"], r["check_name"])
        for r in audit_df.filter("status = 'WARN'").select("table_name", "check_name").collect()
    }
    assert warn_checks == {
        ("gold_project_profitability", "gross_margin_pct_below_minus_100"),
        ("gold_department_finance", "billable_utilization_above_100"),
    }


def test_dag_gold_tasks_wired() -> None:
    dag_path = Path("dags/medallion_daily_dag.py")
    if not dag_path.exists():
        pytest.skip("dags/ directory is not mounted in this container")
    source = dag_path.read_text(encoding="utf-8")
    tree = ast.parse(source, filename=str(dag_path))
    compile(tree, str(dag_path), "exec")

    for removed_placeholder in (
        "gold_project_profitability_todo",
        "gold_department_finance_todo",
        "gold_client_engagement_todo",
        "gold_hr_enps_analytics_todo",
        "gold_employee_churn_features_todo",
    ):
        assert removed_placeholder not in source

    for expected_script in (
        "build_project_profitability.py",
        "build_department_finance.py",
        "build_client_engagement.py",
        "build_hr_enps_analytics.py",
        "build_employee_churn_features.py",
        "dq/gold_gate.py",
        "_delta_log",
    ):
        assert expected_script in source

    assert 'EmptyOperator(task_id="dq_gold_gate")' not in source
    assert 'EmptyOperator(task_id="refresh_reporting_layer")' not in source


def test_airflow_dag_gold_parses_when_airflow_installed() -> None:
    pytest.importorskip("airflow")
    from dags.medallion_daily_dag import dag

    task_ids = {t.task_id: t for t in dag.tasks}
    expected_gold_ids = {
        "gold_marts.gold_project_profitability",
        "gold_marts.gold_department_finance",
        "gold_marts.gold_client_engagement",
        "gold_marts.gold_hr_enps_analytics",
        "gold_marts.gold_employee_churn_features",
        "dq_gold_gate",
        "refresh_reporting_layer",
    }
    assert expected_gold_ids.issubset(task_ids.keys())
    for tid in expected_gold_ids:
        assert type(task_ids[tid]).__name__ == "BashOperator"
        assert "dq_gold_gate" in task_ids[tid].downstream_task_ids or tid in {
            "dq_gold_gate",
            "refresh_reporting_layer",
        }

    assert "refresh_reporting_layer" in task_ids["dq_gold_gate"].downstream_task_ids


def test_reporting_dq_view_parses_and_handles_missing_table(monkeypatch) -> None:
    view_path = Path("reporting/views/dq.py")
    if not view_path.exists():
        pytest.skip("reporting/ directory is not mounted in this container")
    source = view_path.read_text(encoding="utf-8")
    tree = ast.parse(source, filename=str(view_path))
    compile(tree, str(view_path), "exec")

    pytest.importorskip("streamlit")
    import pandas as pd

    from reporting.views import dq as dq_view

    info_messages: list[str] = []
    monkeypatch.setattr(dq_view, "read_delta_table", lambda _path: None)
    monkeypatch.setattr(dq_view.st, "info", lambda msg: info_messages.append(str(msg)))
    dq_view.render()
    assert len(info_messages) == 1

    raw = pd.DataFrame(
        [
            {
                "batch_date": "2026-01-14",
                "layer": "bronze",
                "table_name": "timesheets",
                "check_name": "non_empty_partition",
                "severity": "ERROR",
                "status": "PASS",
                "failed_count": 0,
                "total_count": 100,
            },
            {
                "batch_date": "2026-01-14",
                "layer": "silver",
                "table_name": "silver_timesheets",
                "check_name": "quarantine_missing_project_id",
                "severity": "WARN",
                "status": "WARN",
                "failed_count": 5,
                "total_count": 100,
            },
        ]
    )
    prepared = dq_view._prepare_audit_df(raw)
    vol = dq_view._daily_volume_summary(prepared)
    assert len(vol) == 1
    assert int(vol.iloc[0]["rows_ingested"]) == 100
    assert int(vol.iloc[0]["rows_quarantined"]) == 5
