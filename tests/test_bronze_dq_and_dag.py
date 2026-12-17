"""Unit and integration tests for Bronze DQ checks, Bronze DQ gate, and DAG wiring."""

from __future__ import annotations

import ast
from datetime import date, datetime, timezone
from pathlib import Path

import pytest
from pyspark.sql import Row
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

from dq.bronze_gate import BRONZE_TABLE_SPECS, run_bronze_gate
from dq.checks import check_batch_date, check_expected_schema, check_non_empty_partition
from dq.framework import DQ_AUDIT_SCHEMA, DQGateFailedError
from spark_jobs.bronze.ingest_clients import ingest_clients
from spark_jobs.common.spark_session import join_path


def _seed_bronze_tables(
    spark,
    lakehouse_root: Path,
    batch_date: str,
    *,
    include_fx_rates: bool = True,
    include_surveys: bool = True,
    table_names: tuple[str, ...] | None = None,
) -> None:
    bd = date.fromisoformat(batch_date)
    ts = datetime(2026, 1, 2, 12, 0, 0, tzinfo=timezone.utc)

    table_payloads: dict[str, tuple[StructType, list[tuple]]] = {
        "clients": (
            StructType(
                [
                    StructField("client_id", StringType(), True),
                    StructField("client_name", StringType(), True),
                    StructField("tier", StringType(), True),
                    StructField("_batch_date", DateType(), True),
                    StructField("_ingested_at", TimestampType(), True),
                    StructField("_source_file", StringType(), True),
                ]
            ),
            [("CLI_0001", "Acme", "Gold", bd, ts, "clients.csv")],
        ),
        "projects": (
            StructType(
                [
                    StructField("project_id", StringType(), True),
                    StructField("client_id", StringType(), True),
                    StructField("budget_eur", DoubleType(), True),
                    StructField("status", StringType(), True),
                    StructField("_batch_date", DateType(), True),
                    StructField("_ingested_at", TimestampType(), True),
                    StructField("_source_file", StringType(), True),
                ]
            ),
            [("PRJ_0001", "CLI_0001", 10000.0, "Active", bd, ts, "projects.csv")],
        ),
        "survey_questions": (
            StructType(
                [
                    StructField("question_id", StringType(), True),
                    StructField("dimension", StringType(), True),
                    StructField("scale_min", IntegerType(), True),
                    StructField("scale_max", IntegerType(), True),
                    StructField("prompt_text", StringType(), True),
                    StructField("_batch_date", DateType(), True),
                    StructField("_ingested_at", TimestampType(), True),
                    StructField("_source_file", StringType(), True),
                ]
            ),
            [("Q01", "enps", 0, 10, "Recommend?", bd, ts, "survey_questions.json")],
        ),
        "employees": (
            StructType(
                [
                    StructField("emp_id", StringType(), True),
                    StructField("full_name", StringType(), True),
                    StructField("department", StringType(), True),
                    StructField("role", StringType(), True),
                    StructField("seniority_level", StringType(), True),
                    StructField("hourly_rate_eur", DoubleType(), True),
                    StructField("hire_date", StringType(), True),
                    StructField("last_promotion_date", StringType(), True),
                    StructField("work_mode", StringType(), True),
                    StructField("distance_km", DoubleType(), True),
                    StructField("manager_id", StringType(), True),
                    StructField("is_active", BooleanType(), True),
                    StructField("termination_date", StringType(), True),
                    StructField("churn_type", StringType(), True),
                    StructField("snapshot_date", StringType(), True),
                    StructField("_batch_date", DateType(), True),
                    StructField("_ingested_at", TimestampType(), True),
                    StructField("_source_file", StringType(), True),
                ]
            ),
            [
                (
                    "EMP_0001",
                    "Jane Doe",
                    "Data",
                    "Engineer",
                    "Senior",
                    60.0,
                    "2024-01-01",
                    "2025-01-01",
                    "Remote",
                    5.0,
                    None,
                    True,
                    None,
                    None,
                    batch_date,
                    bd,
                    ts,
                    "employees.csv",
                )
            ],
        ),
        "timesheets": (
            StructType(
                [
                    StructField("ts_id", StringType(), True),
                    StructField("emp_id", StringType(), True),
                    StructField("project_id", StringType(), True),
                    StructField("work_date", DateType(), True),
                    StructField("hours", DoubleType(), True),
                    StructField("_batch_date", DateType(), True),
                    StructField("_ingested_at", TimestampType(), True),
                    StructField("_source_file", StringType(), True),
                ]
            ),
            [("TS-1", "EMP_0001", "PRJ_0001", bd, 8.0, bd, ts, "timesheets.parquet")],
        ),
        "fx_rates": (
            StructType(
                [
                    StructField("rate_date", StringType(), True),
                    StructField("currency_from", StringType(), True),
                    StructField("currency_to", StringType(), True),
                    StructField("rate", DoubleType(), True),
                    StructField("_batch_date", DateType(), True),
                    StructField("_ingested_at", TimestampType(), True),
                    StructField("_source_file", StringType(), True),
                ]
            ),
            [(batch_date, "EUR", "USD", 1.09, bd, ts, "fx_rates.json")] if include_fx_rates else [],
        ),
        "invoices": (
            StructType(
                [
                    StructField("inv_id", StringType(), True),
                    StructField("client_id", StringType(), True),
                    StructField("project_id", StringType(), True),
                    StructField("amount", DoubleType(), True),
                    StructField("currency", StringType(), True),
                    StructField("issued_at", StringType(), True),
                    StructField("paid_at", StringType(), True),
                    StructField("_batch_date", DateType(), True),
                    StructField("_ingested_at", TimestampType(), True),
                    StructField("_source_file", StringType(), True),
                ]
            ),
            [
                (
                    "INV-1",
                    "CLI_0001",
                    "PRJ_0001",
                    1000.0,
                    "EUR",
                    batch_date,
                    None,
                    bd,
                    ts,
                    "invoices.jsonl",
                )
            ],
        ),
        "expenses": (
            StructType(
                [
                    StructField("exp_id", StringType(), True),
                    StructField("department", StringType(), True),
                    StructField("category", StringType(), True),
                    StructField("amount", DoubleType(), True),
                    StructField("currency", StringType(), True),
                    StructField("expense_date", StringType(), True),
                    StructField("_batch_date", DateType(), True),
                    StructField("_ingested_at", TimestampType(), True),
                    StructField("_source_file", StringType(), True),
                ]
            ),
            [
                (
                    "EXP-1",
                    "Data",
                    "Hardware",
                    250.0,
                    "EUR",
                    batch_date,
                    bd,
                    ts,
                    "expenses.csv",
                )
            ],
        ),
        "crm_events": (
            StructType(
                [
                    StructField("event_id", StringType(), True),
                    StructField("client_id", StringType(), True),
                    StructField("event_type", StringType(), True),
                    StructField("timestamp", StringType(), True),
                    StructField("payload", StringType(), True),
                    StructField("_batch_date", DateType(), True),
                    StructField("_ingested_at", TimestampType(), True),
                    StructField("_source_file", StringType(), True),
                ]
            ),
            [
                (
                    "EVT-1",
                    "CLI_0001",
                    "page_view",
                    f"{batch_date}T00:00:00Z",
                    '{"path":"/"}',
                    bd,
                    ts,
                    "crm_events.jsonl",
                )
            ],
        ),
        "employee_surveys": (
            StructType(
                [
                    StructField("survey_id", StringType(), True),
                    StructField("emp_id", StringType(), True),
                    StructField("submitted_at", StringType(), True),
                    StructField("enps_score", IntegerType(), True),
                    StructField("overall_comment", StringType(), True),
                    StructField(
                        "answers",
                        ArrayType(
                            StructType(
                                [
                                    StructField("question_id", StringType(), True),
                                    StructField("dimension", StringType(), True),
                                    StructField("numeric_score", IntegerType(), True),
                                    StructField("written_answer", StringType(), True),
                                ]
                            )
                        ),
                        True,
                    ),
                    StructField("_batch_date", DateType(), True),
                    StructField("_ingested_at", TimestampType(), True),
                    StructField("_source_file", StringType(), True),
                ]
            ),
            [
                (
                    "SRV-1",
                    "EMP_0001",
                    f"{batch_date}T08:00:00Z",
                    9,
                    "Great",
                    [("Q01", "enps", 9, "Good")],
                    bd,
                    ts,
                    "surveys.jsonl",
                )
            ]
            if include_surveys
            else [],
        ),
    }

    spec_map = {s.table_name: s for s in BRONZE_TABLE_SPECS}
    selected = set(table_names) if table_names is not None else set(table_payloads)
    for table_name, (schema, rows) in table_payloads.items():
        if table_name not in selected:
            continue
        df = spark.createDataFrame(rows, schema=schema)
        target_path = join_path(str(lakehouse_root), "bronze", table_name)
        writer = df.write.format("delta").mode("overwrite").option("overwriteSchema", "true")
        if spec_map[table_name].is_daily:
            writer = writer.partitionBy("_batch_date")
        writer.save(target_path)


def test_check_non_empty_partition_weekday_and_weekend(spark) -> None:
    schema = StructType([StructField("id", StringType(), True)])
    non_empty = spark.createDataFrame([("1",)], schema=schema)
    empty = spark.createDataFrame([], schema=schema)

    res_pass = check_non_empty_partition(
        non_empty,
        run_id="r1",
        batch_date="2026-01-02",
        layer="bronze",
        table_name="timesheets",
    )
    assert res_pass.status == "PASS"
    assert res_pass.failed_count == 0
    assert res_pass.total_count == 1

    res_weekday_fail = check_non_empty_partition(
        empty,
        run_id="r1",
        batch_date="2026-01-02",
        layer="bronze",
        table_name="timesheets",
    )
    assert res_weekday_fail.status == "FAIL"
    assert res_weekday_fail.failed_count == 1

    for weekend_date in ("2026-01-03", "2026-01-04"):
        res_weekend = check_non_empty_partition(
            empty,
            run_id="r1",
            batch_date=weekend_date,
            layer="bronze",
            table_name="fx_rates",
            allow_weekends_empty=True,
        )
        assert res_weekend.status == "PASS"
        assert res_weekend.failed_count == 0

    res_monday_fx_fail = check_non_empty_partition(
        empty,
        run_id="r1",
        batch_date="2026-01-05",
        layer="bronze",
        table_name="fx_rates",
        allow_weekends_empty=True,
    )
    assert res_monday_fx_fail.status == "FAIL"

    res_warn = check_non_empty_partition(
        empty,
        run_id="r1",
        batch_date="2026-01-05",
        layer="bronze",
        table_name="employee_surveys",
        severity="WARN",
    )
    assert res_warn.status == "WARN"


def test_check_expected_schema_sequence_and_mapping(spark) -> None:
    df = spark.createDataFrame(
        [("CLI_1", 100.0)],
        schema=StructType(
            [
                StructField("client_id", StringType(), True),
                StructField("budget_eur", DoubleType(), True),
            ]
        ),
    )

    assert (
        check_expected_schema(
            df,
            ["client_id", "budget_eur"],
            run_id="r1",
            batch_date="2026-01-02",
            layer="bronze",
            table_name="projects",
        ).status
        == "PASS"
    )

    missing_res = check_expected_schema(
        df,
        ["client_id", "budget_eur", "status"],
        run_id="r1",
        batch_date="2026-01-02",
        layer="bronze",
        table_name="projects",
    )
    assert missing_res.status == "FAIL"
    assert missing_res.failed_count == 1

    assert (
        check_expected_schema(
            df,
            {"client_id": "string", "budget_eur": DoubleType()},
            run_id="r1",
            batch_date="2026-01-02",
            layer="bronze",
            table_name="projects",
        ).status
        == "PASS"
    )

    bad_type = check_expected_schema(
        df,
        {"client_id": "string", "budget_eur": "string"},
        run_id="r1",
        batch_date="2026-01-02",
        layer="bronze",
        table_name="projects",
    )
    assert bad_type.status == "FAIL"
    assert bad_type.failed_count == 1


def test_check_batch_date(spark) -> None:
    schema = StructType(
        [
            StructField("id", StringType(), True),
            StructField("_batch_date", DateType(), True),
        ]
    )
    good_df = spark.createDataFrame([Row("1", date(2026, 1, 2))], schema=schema)
    assert (
        check_batch_date(
            good_df,
            run_id="r1",
            batch_date="2026-01-02",
            layer="bronze",
            table_name="clients",
        ).status
        == "PASS"
    )

    bad_df = spark.createDataFrame(
        [Row("1", date(2026, 1, 2)), Row("2", None), Row("3", date(2026, 1, 1))],
        schema=schema,
    )
    res_bad = check_batch_date(
        bad_df,
        run_id="r1",
        batch_date="2026-01-02",
        layer="bronze",
        table_name="clients",
    )
    assert res_bad.status == "FAIL"
    assert res_bad.failed_count == 2
    assert res_bad.total_count == 3


def test_run_bronze_gate_passes_and_is_idempotent(spark, tmp_path: Path) -> None:
    lakehouse_root = tmp_path / "lakehouse"
    _seed_bronze_tables(spark, lakehouse_root, "2026-01-02")

    res1 = run_bronze_gate(
        spark,
        batch_date="2026-01-02",
        lakehouse_root=str(lakehouse_root),
        run_id="bronze-run-1",
    )
    res2 = run_bronze_gate(
        spark,
        batch_date="2026-01-02",
        lakehouse_root=str(lakehouse_root),
        run_id="bronze-run-2",
    )

    audit_df = spark.read.format("delta").load(
        join_path(str(lakehouse_root), "dq", "dq_audit_results")
    )
    assert audit_df.schema.names == DQ_AUDIT_SCHEMA.names
    assert audit_df.count() == len(res1) == len(res2)
    assert audit_df.filter("status != 'PASS'").count() == 0
    assert {r["run_id"] for r in audit_df.select("run_id").distinct().collect()} == {"bronze-run-2"}

    # Weekend run with empty fx_rates and non-wave empty employee_surveys should also PASS.
    _seed_bronze_tables(
        spark,
        lakehouse_root,
        "2026-01-03",
        include_fx_rates=False,
        include_surveys=False,
        table_names=("fx_rates", "employee_surveys"),
    )
    weekend_res = run_bronze_gate(
        spark,
        batch_date="2026-01-03",
        lakehouse_root=str(lakehouse_root),
        run_id="bronze-weekend-1",
        table_names=("fx_rates", "employee_surveys"),
    )
    assert all(r.status == "PASS" for r in weekend_res)


def test_run_bronze_gate_fails_on_missing_weekday_fx_or_missing_table(
    spark, tmp_path: Path
) -> None:
    lakehouse_root = tmp_path / "lakehouse"
    _seed_bronze_tables(
        spark,
        lakehouse_root,
        "2026-01-05",
        include_fx_rates=False,
        table_names=("fx_rates",),
    )

    with pytest.raises(DQGateFailedError, match="fx_rates.non_empty_partition"):
        run_bronze_gate(
            spark,
            batch_date="2026-01-05",
            lakehouse_root=str(lakehouse_root),
            run_id="bronze-fail-fx",
            table_names=("fx_rates", "projects"),
        )

    audit_df = spark.read.format("delta").load(
        join_path(str(lakehouse_root), "dq", "dq_audit_results")
    )
    assert audit_df.filter("table_name = 'fx_rates' AND status = 'FAIL'").count() == 1
    assert audit_df.filter("table_name = 'projects' AND check_name = 'table_exists'").count() == 1


def test_run_bronze_gate_allows_uncreated_optional_or_weekend_tables(spark, tmp_path: Path) -> None:
    lakehouse_root = tmp_path / "lakehouse"

    weekend_res = run_bronze_gate(
        spark,
        batch_date="2026-01-03",
        lakehouse_root=str(lakehouse_root),
        run_id="bronze-missing-ok",
        table_names=("fx_rates", "employee_surveys"),
    )
    assert [r.status for r in weekend_res] == ["PASS", "PASS"]

    with pytest.raises(DQGateFailedError, match="fx_rates.table_exists"):
        run_bronze_gate(
            spark,
            batch_date="2026-01-05",
            lakehouse_root=str(lakehouse_root),
            run_id="bronze-missing-weekday-fx",
            table_names=("fx_rates", "employee_surveys"),
        )


def test_dag_bronze_tasks_wired() -> None:
    dag_path = Path("dags/medallion_daily_dag.py")
    if not dag_path.exists():
        pytest.skip("dags/ directory is not mounted in this container")
    source = dag_path.read_text(encoding="utf-8")
    tree = ast.parse(source, filename=str(dag_path))
    compile(tree, str(dag_path), "exec")

    for removed_placeholder in (
        "ingest_reference_todo",
        "ingest_hr_todo",
        "ingest_finance_todo",
        "ingest_crm_surveys_todo",
    ):
        assert removed_placeholder not in source

    for expected_script in (
        "ingest_clients.py",
        "ingest_reference.py",
        "ingest_hr.py",
        "ingest_finance.py",
        "ingest_crm_surveys.py",
        "dq/bronze_gate.py",
    ):
        assert expected_script in source

    assert 'EmptyOperator(task_id="dq_bronze_gate")' not in source


def test_airflow_dag_parses_when_airflow_installed() -> None:
    pytest.importorskip("airflow")
    from dags.medallion_daily_dag import dag

    task_ids = {t.task_id: t for t in dag.tasks}
    expected_bronze_ids = {
        "sense_landing_files",
        "bronze_ingest.ingest_clients",
        "bronze_ingest.ingest_reference",
        "bronze_ingest.ingest_hr",
        "bronze_ingest.ingest_finance",
        "bronze_ingest.ingest_crm_surveys",
        "dq_bronze_gate",
    }
    assert expected_bronze_ids.issubset(task_ids.keys())
    for tid in expected_bronze_ids:
        assert type(task_ids[tid]).__name__ == "BashOperator"


def test_ingest_clients_then_bronze_gate(spark, tmp_path: Path) -> None:
    landing_root = tmp_path / "landing"
    lakehouse_root = tmp_path / "lakehouse"
    clients_dir = landing_root / "clients"
    clients_dir.mkdir(parents=True, exist_ok=True)
    (clients_dir / "clients.csv").write_text(
        "client_id,client_name,tier\nVIP_CORP_001,VIP Corp,Enterprise\n",
        encoding="utf-8",
    )

    ingest_clients(
        spark,
        batch_date="2026-01-01",
        landing_root=str(landing_root),
        lakehouse_root=str(lakehouse_root),
    )
    results = run_bronze_gate(
        spark,
        batch_date="2026-01-01",
        lakehouse_root=str(lakehouse_root),
        run_id="bronze-clients-smoke",
        table_names=("clients",),
    )
    assert len(results) == 5
    assert all(r.status == "PASS" for r in results)
