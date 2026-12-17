"""Unit and integration tests for Silver DQ checks, Silver DQ gate, and DAG wiring."""

from __future__ import annotations

import ast
from datetime import date, datetime, timezone
from pathlib import Path

import pytest
from pyspark.sql.types import (
    ArrayType,
    BooleanType,
    DateType,
    DoubleType,
    IntegerType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

from dq.checks import (
    check_quarantine_ratio,
    check_scd2_no_overlaps,
    check_unique_key,
    check_zero_null_eur,
)
from dq.framework import DQ_AUDIT_SCHEMA, DQGateFailedError
from dq.silver_gate import SILVER_TABLE_SPECS, run_silver_gate
from spark_jobs.common.spark_session import join_path


def _seed_silver_tables(
    spark,
    lakehouse_root: Path,
    batch_date: str,
    *,
    include_surveys: bool = True,
    overlap_scd2: bool = False,
    null_invoice_eur: bool = False,
    quarantine_timesheets_count: int = 1,
    table_names: tuple[str, ...] | None = None,
) -> None:
    bd = date.fromisoformat(batch_date)
    ts = datetime(2026, 1, 5, 12, 0, 0, tzinfo=timezone.utc)

    scd2_rows = [
        (
            "EMP_0001",
            "Data",
            "Engineer",
            55.0,
            True,
            date(2026, 1, 1),
            date(2026, 1, 4) if overlap_scd2 else date(2026, 1, 3),
            False,
            bd,
        ),
        (
            "EMP_0001",
            "Data",
            "Senior Engineer",
            65.0,
            True,
            date(2026, 1, 3),
            date(9999, 12, 31),
            True,
            bd,
        ),
    ]

    table_payloads: dict[str, tuple[StructType, list[tuple]]] = {
        "silver_clients": (
            StructType(
                [
                    StructField("client_id", StringType(), True),
                    StructField("client_name", StringType(), True),
                    StructField("tier", StringType(), True),
                    StructField("_batch_date", DateType(), True),
                ]
            ),
            [("CLI_0001", "Acme", "Gold", bd)],
        ),
        "silver_projects": (
            StructType(
                [
                    StructField("project_id", StringType(), True),
                    StructField("client_id", StringType(), True),
                    StructField("budget_eur", DoubleType(), True),
                    StructField("status", StringType(), True),
                    StructField("_batch_date", DateType(), True),
                ]
            ),
            [("PRJ_0001", "CLI_0001", 50000.0, "Active", bd)],
        ),
        "silver_employees_scd2": (
            StructType(
                [
                    StructField("emp_id", StringType(), True),
                    StructField("department", StringType(), True),
                    StructField("role", StringType(), True),
                    StructField("hourly_rate_eur", DoubleType(), True),
                    StructField("is_active", BooleanType(), True),
                    StructField("valid_from", DateType(), True),
                    StructField("valid_to", DateType(), True),
                    StructField("is_current", BooleanType(), True),
                    StructField("_batch_date", DateType(), True),
                ]
            ),
            scd2_rows,
        ),
        "silver_fx_rates_daily": (
            StructType(
                [
                    StructField("rate_date", DateType(), True),
                    StructField("currency_from", StringType(), True),
                    StructField("currency_to", StringType(), True),
                    StructField("rate", DoubleType(), True),
                    StructField("_batch_date", DateType(), True),
                ]
            ),
            [(bd, "USD", "EUR", 0.92, bd)],
        ),
        "silver_timesheets": (
            StructType(
                [
                    StructField("ts_id", StringType(), True),
                    StructField("emp_id", StringType(), True),
                    StructField("project_id", StringType(), True),
                    StructField("work_date", DateType(), True),
                    StructField("hours", DoubleType(), True),
                    StructField("_batch_date", DateType(), True),
                ]
            ),
            [(f"TS-{i}", "EMP_0001", "PRJ_0001", bd, 4.0, bd) for i in range(20)],
        ),
        "silver_invoices": (
            StructType(
                [
                    StructField("inv_id", StringType(), True),
                    StructField("client_id", StringType(), True),
                    StructField("project_id", StringType(), True),
                    StructField("amount", DoubleType(), True),
                    StructField("currency", StringType(), True),
                    StructField("issued_date", DateType(), True),
                    StructField("paid_date", DateType(), True),
                    StructField("amount_eur", DoubleType(), True),
                    StructField("is_credit_note", BooleanType(), True),
                    StructField("net_amount_eur", DoubleType(), True),
                    StructField("_batch_date", DateType(), True),
                ]
            ),
            [
                (
                    "INV-1",
                    "CLI_0001",
                    "PRJ_0001",
                    -200.0,
                    "EUR",
                    bd,
                    None,
                    None if null_invoice_eur else -200.0,
                    True,
                    None if null_invoice_eur else -200.0,
                    bd,
                )
            ],
        ),
        "silver_expenses": (
            StructType(
                [
                    StructField("exp_id", StringType(), True),
                    StructField("department", StringType(), True),
                    StructField("category", StringType(), True),
                    StructField("amount", DoubleType(), True),
                    StructField("currency", StringType(), True),
                    StructField("expense_date", DateType(), True),
                    StructField("amount_eur", DoubleType(), True),
                    StructField("_batch_date", DateType(), True),
                ]
            ),
            [("EXP-1", "Data", "Hardware", 100.0, "EUR", bd, 100.0, bd)],
        ),
        "silver_crm_events": (
            StructType(
                [
                    StructField("event_id", StringType(), True),
                    StructField("client_id", StringType(), True),
                    StructField("event_type", StringType(), True),
                    StructField("timestamp", TimestampType(), True),
                    StructField("client_tier", StringType(), True),
                    StructField("_batch_date", DateType(), True),
                ]
            ),
            [("EVT-1", "CLI_0001", "page_view", ts, "Gold", bd)],
        ),
        "silver_survey_responses": (
            StructType(
                [
                    StructField("survey_id", StringType(), True),
                    StructField("emp_id", StringType(), True),
                    StructField("enps_score", IntegerType(), True),
                    StructField("enps_category", StringType(), True),
                    StructField("_batch_date", DateType(), True),
                ]
            ),
            [("SRV-1", "EMP_0001", 9, "Promoter", bd)] if include_surveys else [],
        ),
        "silver_survey_answers": (
            StructType(
                [
                    StructField("survey_id", StringType(), True),
                    StructField("question_id", StringType(), True),
                    StructField("dimension", StringType(), True),
                    StructField("numeric_score", IntegerType(), True),
                    StructField("has_written_comment", BooleanType(), True),
                    StructField("_batch_date", DateType(), True),
                ]
            ),
            [("SRV-1", "Q01", "enps", 9, True, bd)] if include_surveys else [],
        ),
    }

    spec_map = {s.table_name: s for s in SILVER_TABLE_SPECS}
    selected = set(table_names) if table_names is not None else set(table_payloads)
    for table_name, (schema, rows) in table_payloads.items():
        if table_name not in selected:
            continue
        df = spark.createDataFrame(rows, schema=schema)
        target_path = join_path(str(lakehouse_root), "silver", table_name)
        writer = df.write.format("delta").mode("overwrite").option("overwriteSchema", "true")
        if spec_map[table_name].is_daily:
            writer = writer.partitionBy("_batch_date")
        writer.save(target_path)

    if "silver_timesheets" in selected and quarantine_timesheets_count > 0:
        q_schema = StructType(
            [
                StructField("ts_id", StringType(), True),
                StructField("dq_reasons", ArrayType(StringType()), True),
                StructField("_batch_date", DateType(), True),
            ]
        )
        q_rows = [(f"TS-Q-{i}", ["invalid_hours"], bd) for i in range(quarantine_timesheets_count)]
        q_df = spark.createDataFrame(q_rows, schema=q_schema)
        q_path = join_path(str(lakehouse_root), "silver_quarantine", "timesheets")
        q_df.write.format("delta").mode("overwrite").partitionBy("_batch_date").save(q_path)


def test_check_unique_key(spark) -> None:
    schema = StructType(
        [
            StructField("emp_id", StringType(), True),
            StructField("valid_from", StringType(), True),
        ]
    )
    unique_df = spark.createDataFrame(
        [("EMP_1", "2026-01-01"), ("EMP_1", "2026-01-05")],
        schema=schema,
    )
    res_ok = check_unique_key(
        unique_df,
        ["emp_id", "valid_from"],
        run_id="r1",
        batch_date="2026-01-05",
        layer="silver",
        table_name="silver_employees_scd2",
    )
    assert res_ok.status == "PASS"
    assert res_ok.check_name == "unique_emp_id_valid_from"
    assert res_ok.failed_count == 0

    dup_df = spark.createDataFrame(
        [("EMP_1", "2026-01-01"), ("EMP_1", "2026-01-01"), ("EMP_2", "2026-01-01")],
        schema=schema,
    )
    res_fail = check_unique_key(
        dup_df,
        ["emp_id", "valid_from"],
        run_id="r1",
        batch_date="2026-01-05",
        layer="silver",
        table_name="silver_employees_scd2",
    )
    assert res_fail.status == "FAIL"
    assert res_fail.failed_count == 1
    assert res_fail.total_count == 3


def test_check_scd2_no_overlaps_half_open_and_closed(spark) -> None:
    schema = StructType(
        [
            StructField("emp_id", StringType(), True),
            StructField("valid_from", DateType(), True),
            StructField("valid_to", DateType(), True),
        ]
    )
    contiguous_half_open = spark.createDataFrame(
        [
            ("EMP_1", date(2026, 1, 1), date(2026, 1, 5)),
            ("EMP_1", date(2026, 1, 5), date(9999, 12, 31)),
        ],
        schema=schema,
    )
    assert (
        check_scd2_no_overlaps(contiguous_half_open, run_id="r1", batch_date="2026-01-05").status
        == "PASS"
    )
    assert (
        check_scd2_no_overlaps(
            contiguous_half_open,
            run_id="r1",
            batch_date="2026-01-05",
            closed_intervals=True,
        ).status
        == "FAIL"
    )

    overlapping = spark.createDataFrame(
        [
            ("EMP_1", date(2026, 1, 1), date(2026, 1, 6)),
            ("EMP_1", date(2026, 1, 5), date(9999, 12, 31)),
        ],
        schema=schema,
    )
    res_overlap = check_scd2_no_overlaps(overlapping, run_id="r1", batch_date="2026-01-05")
    assert res_overlap.status == "FAIL"
    assert res_overlap.failed_count == 1


def test_check_zero_null_eur_and_quarantine_ratio(spark) -> None:
    schema = StructType([StructField("amount_eur", DoubleType(), True)])
    ok_df = spark.createDataFrame([(100.0,), (-50.0,)], schema=schema)
    bad_df = spark.createDataFrame([(100.0,), (None,)], schema=schema)

    assert (
        check_zero_null_eur(
            ok_df,
            "amount_eur",
            run_id="r1",
            batch_date="2026-01-05",
            layer="silver",
            table_name="silver_invoices",
        ).status
        == "PASS"
    )
    res_bad = check_zero_null_eur(
        bad_df,
        "amount_eur",
        run_id="r1",
        batch_date="2026-01-05",
        layer="silver",
        table_name="silver_invoices",
    )
    assert res_bad.status == "FAIL"
    assert res_bad.failed_count == 1

    assert (
        check_quarantine_ratio(
            95, 5, run_id="r1", batch_date="2026-01-05", table_name="silver_timesheets"
        ).status
        == "PASS"
    )
    res_warn = check_quarantine_ratio(
        90, 10, run_id="r1", batch_date="2026-01-05", table_name="silver_timesheets"
    )
    assert res_warn.status == "WARN"
    assert res_warn.failed_count == 10


def test_run_silver_gate_passes_and_is_idempotent(spark, tmp_path: Path) -> None:
    lakehouse_root = tmp_path / "lakehouse"
    _seed_silver_tables(spark, lakehouse_root, "2026-01-05", include_surveys=False)

    res1 = run_silver_gate(
        spark,
        batch_date="2026-01-05",
        lakehouse_root=str(lakehouse_root),
        run_id="silver-run-1",
    )
    res2 = run_silver_gate(
        spark,
        batch_date="2026-01-05",
        lakehouse_root=str(lakehouse_root),
        run_id="silver-run-2",
    )

    audit_df = spark.read.format("delta").load(
        join_path(str(lakehouse_root), "dq", "dq_audit_results")
    )
    assert audit_df.schema.names == DQ_AUDIT_SCHEMA.names
    assert audit_df.count() == len(res1) == len(res2)
    assert audit_df.filter("status != 'PASS'").count() == 0
    assert {r["run_id"] for r in audit_df.select("run_id").distinct().collect()} == {"silver-run-2"}


def test_run_silver_gate_fails_on_error_and_warns_on_high_quarantine(spark, tmp_path: Path) -> None:
    lakehouse_root = tmp_path / "lakehouse"
    _seed_silver_tables(
        spark,
        lakehouse_root,
        "2026-01-05",
        overlap_scd2=True,
        null_invoice_eur=True,
        quarantine_timesheets_count=5,  # 5 / (20 + 5) = 20% > 8% -> WARN
        table_names=("silver_employees_scd2", "silver_invoices", "silver_timesheets"),
    )

    with pytest.raises(DQGateFailedError) as exc_info:
        run_silver_gate(
            spark,
            batch_date="2026-01-05",
            lakehouse_root=str(lakehouse_root),
            run_id="silver-fail-1",
            table_names=("silver_employees_scd2", "silver_invoices", "silver_timesheets"),
        )

    msg = str(exc_info.value)
    assert "silver_employees_scd2.scd2_no_overlaps" in msg
    assert "silver_invoices.zero_null_amount_eur" in msg

    audit_df = spark.read.format("delta").load(
        join_path(str(lakehouse_root), "dq", "dq_audit_results")
    )
    assert (
        audit_df.filter(
            "table_name = 'silver_timesheets' AND check_name = 'quarantine_ratio'"
        ).first()["status"]
        == "WARN"
    )


def test_dag_silver_tasks_wired() -> None:
    dag_path = Path("dags/medallion_daily_dag.py")
    if not dag_path.exists():
        pytest.skip("dags/ directory is not mounted in this container")
    source = dag_path.read_text(encoding="utf-8")
    tree = ast.parse(source, filename=str(dag_path))
    compile(tree, str(dag_path), "exec")

    for removed_placeholder in (
        "transform_employees_scd2_todo",
        "transform_fx_rates_todo",
        "transform_timesheets_todo",
        "transform_invoices_expenses_todo",
        "transform_crm_events_todo",
        "transform_surveys_todo",
    ):
        assert removed_placeholder not in source

    for expected_script in (
        "transform_clients.py",
        "transform_reference.py",
        "transform_employees_scd2.py",
        "transform_fx_rates.py",
        "transform_timesheets.py",
        "transform_invoices_expenses.py",
        "transform_crm_events.py",
        "transform_surveys.py",
        "dq/silver_gate.py",
    ):
        assert expected_script in source

    assert 'EmptyOperator(task_id="dq_silver_gate")' not in source


def test_airflow_dag_silver_parses_when_airflow_installed() -> None:
    pytest.importorskip("airflow")
    from dags.medallion_daily_dag import dag

    task_ids = {t.task_id: t for t in dag.tasks}
    expected_silver_ids = {
        "silver_transform.transform_clients",
        "silver_transform.transform_reference",
        "silver_transform.transform_employees_scd2",
        "silver_transform.transform_fx_rates",
        "silver_transform.transform_timesheets",
        "silver_transform.transform_invoices_expenses",
        "silver_transform.transform_crm_events",
        "silver_transform.transform_surveys",
        "dq_silver_gate",
    }
    assert expected_silver_ids.issubset(task_ids.keys())
    for tid in expected_silver_ids:
        assert type(task_ids[tid]).__name__ == "BashOperator"

    assert (
        "silver_transform.transform_timesheets"
        in task_ids["silver_transform.transform_employees_scd2"].downstream_task_ids
    )
    assert (
        "silver_transform.transform_invoices_expenses"
        in task_ids["silver_transform.transform_fx_rates"].downstream_task_ids
    )
    assert (
        "silver_transform.transform_invoices_expenses"
        in task_ids["silver_transform.transform_reference"].downstream_task_ids
    )
    assert (
        "silver_transform.transform_crm_events"
        in task_ids["silver_transform.transform_clients"].downstream_task_ids
    )
