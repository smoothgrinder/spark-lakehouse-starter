"""Tests for the Bronze layer (`spark_jobs/bronze/*`) on small synthetic Landing Zone fixtures.

Covered Bronze requirements (`docs/STUDENT_ASSIGNMENT.md`, Section 4.2.A):
- all 10 datasets ingested, technical metadata on every row,
- zero lossy transformations (raw strings, raw nested JSON, raw JSONL line),
- idempotent re-runs (daily partitions replaced, full loads overwritten, no duplicate
  rows in Bronze nor in `dq_audit_results`),
- weekday-only `fx_rates` and pulse-only `employee_surveys` handled without failing,
- a missing mandatory partition fails hard after being audited.
"""

from __future__ import annotations

import json
from datetime import date
from pathlib import Path

import pytest
from pyspark.sql import SparkSession
from pyspark.sql import types as T

from dq.framework import DQGateFailedError
from spark_jobs.bronze import ingest_crm_surveys, ingest_finance, ingest_hr, ingest_reference
from spark_jobs.bronze.common import (
    chunked,
    has_data_files,
    ingest_datasets_range,
    iter_dates,
    json_array_reader,
    jsonl_reader,
    read_csv_raw,
)
from spark_jobs.common.spark_session import join_path

FRIDAY = "2026-01-02"
SATURDAY = "2026-01-03"
MONDAY = "2026-01-05"

EMPLOYEE_HEADER = (
    "emp_id,full_name,department,role,seniority_level,hourly_rate_eur,hire_date,"
    "last_promotion_date,work_mode,distance_km,manager_id,is_active,termination_date,"
    "churn_type,snapshot_date"
)
EMPLOYEE_ROWS = [
    'E0001,"Doe, Jane",Data,Data Engineer,Senior,85.50,2021-03-01,2024-01-15,Hybrid,'
    "12.0,E0100,true,,,{d}",
    "E0002,John Smith,Sales,Account Executive,Mid,60.00,2023-07-10,,Onsite,3.5,,false,"
    "2026-01-01,voluntary,{d}",
]


# ---------------------------------------------------------------------------
# Landing Zone fixture builders
# ---------------------------------------------------------------------------
def _write(path: Path, content: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(content, encoding="utf-8")


def _jsonl(rows: list[dict]) -> str:
    return "\n".join(json.dumps(r) for r in rows) + "\n"


def _write_employees(landing: Path, day: str) -> None:
    rows = [r.format(d=day) for r in EMPLOYEE_ROWS]
    _write(
        landing / "employees" / f"date={day}" / "part-000.csv",
        "\n".join([EMPLOYEE_HEADER, *rows]) + "\n",
    )


def _write_timesheets(spark: SparkSession, landing: Path, day: str) -> None:
    schema = "ts_id string, emp_id string, project_id string, work_date date, hours double"
    rows = [
        ("TS1", "E0001", "PRJ_0001", date.fromisoformat(day), 8.0),
        ("TS1", "E0001", "PRJ_0001", date.fromisoformat(day), 8.0),  # exact duplicate
        ("TS2", "E0002", None, date.fromisoformat(day), 25.0),  # anomalies kept in Bronze
    ]
    target = str(landing / "timesheets" / f"date={day}")
    spark.createDataFrame(rows, schema).coalesce(1).write.mode("overwrite").parquet(target)


def _write_fx(landing: Path, day: str) -> None:
    pairs = [("EUR", "USD"), ("EUR", "CZK"), ("USD", "EUR"), ("USD", "CZK"), ("CZK", "EUR")]
    pairs.append(("CZK", "USD"))
    records = [
        {"rate_date": day, "currency_from": f, "currency_to": t, "rate": 1.0 + i / 10}
        for i, (f, t) in enumerate(pairs)
    ]
    _write(landing / "fx_rates" / f"date={day}" / "part-000.json", json.dumps(records, indent=2))


INVOICES = [
    {
        "inv_id": "INV1",
        "client_id": "CLI_0002",
        "project_id": "PRJ_0001",
        "amount": 1500.75,
        "currency": "USD",
        "issued_at": "15.01.2026",
        "paid_at": None,
    },
    {
        "inv_id": "INV2",
        "client_id": "CLI_0002",
        "project_id": "PRJ_ORPHAN_1",
        "amount": -120.5,
        "currency": "EUR",
        "issued_at": "2026-01-02",
        "paid_at": "2026-01-20",
    },
]


def _write_invoices_expenses(landing: Path, day: str) -> None:
    _write(landing / "invoices" / f"date={day}" / "part-000.jsonl", _jsonl(INVOICES))
    _write(
        landing / "expenses" / f"date={day}" / "part-000.csv",
        "exp_id,department,category,amount,currency,expense_date\n"
        f"EXP1,Data,Cloud Infrastructure,250.00,EUR,{day}\n"
        f"EXP1,Data,Cloud Infrastructure,250.10,EUR,{day}\n",
    )


CRM_EVENTS = [
    {
        "event_id": "EV1",
        "client_id": "VIP_CORP_001",
        "event_type": "api_call",
        "timestamp": "2026-01-02T10:15:00Z",
        "payload": {"endpoint": "/v1/orders", "latency_ms": 123, "tags": ["a", "b"]},
    },
    {
        "event_id": "EV2",
        "client_id": "CLI_0002",
        "event_type": "support_ticket",
        "timestamp": "2026-01-02T11:00:00Z",
        "payload": {"priority": "critical", "nested": {"x": 1}},
    },
]
SURVEY = {
    "survey_id": "S1",
    "emp_id": "E0001",
    "submitted_at": "2026-01-02T09:00:00Z",
    "enps_score": 9,
    "overall_comment": "Great team",
    "answers": [
        {"question_id": "Q01", "dimension": "enps", "numeric_score": 9, "written_answer": "ok"},
        {"question_id": "Q02", "dimension": "work_life_balance", "numeric_score": 11},
    ],
}


def _write_crm_surveys(landing: Path, day: str, with_surveys: bool) -> None:
    _write(landing / "crm_events" / f"date={day}" / "part-000.jsonl", _jsonl(CRM_EVENTS))
    if with_surveys:
        _write(
            landing / "employee_surveys" / f"date={day}" / "part-000.jsonl",
            _jsonl([SURVEY, SURVEY]),  # duplicate submission kept in Bronze
        )


def _write_reference(landing: Path) -> None:
    _write(
        landing / "projects" / "projects.csv",
        "project_id,client_id,budget_eur,status\n"
        "PRJ_0001,CLI_0002,150000.00,Active\n"
        "PRJ_0002,VIP_CORP_001,90000.50,Planned\n",
    )
    questions = [
        {
            "question_id": f"Q{i:02d}",
            "dimension": "enps" if i == 1 else f"driver_{i}",
            "scale_min": 0 if i == 1 else 1,
            "scale_max": 10 if i == 1 else 5,
            "prompt_text": f"Question {i}",
        }
        for i in range(1, 11)
    ]
    _write(landing / "survey_questions" / "survey_questions.json", json.dumps(questions))


def _bronze(spark: SparkSession, lakehouse: Path, table: str):
    return spark.read.format("delta").load(join_path(str(lakehouse), "bronze", table))


def _audit(spark: SparkSession, lakehouse: Path):
    return spark.read.format("delta").load(join_path(str(lakehouse), "dq", "dq_audit_results"))


def _roots(tmp_path: Path) -> tuple[Path, Path]:
    return tmp_path / "landing", tmp_path / "lakehouse"


# ---------------------------------------------------------------------------
# Readers & helpers (no Delta needed)
# ---------------------------------------------------------------------------
def test_iter_dates_inclusive_range() -> None:
    assert list(iter_dates(FRIDAY)) == [FRIDAY]
    assert list(iter_dates(FRIDAY, MONDAY)) == [FRIDAY, SATURDAY, "2026-01-04", MONDAY]
    with pytest.raises(ValueError):
        list(iter_dates(MONDAY, FRIDAY))


def test_has_data_files_ignores_markers_and_missing(spark, tmp_path: Path) -> None:
    landing, _ = _roots(tmp_path)
    assert not has_data_files(spark, str(landing / "fx_rates" / f"date={SATURDAY}"))
    _write(landing / "only_markers" / "_SUCCESS", "")
    assert not has_data_files(spark, str(landing / "only_markers"))
    _write_fx(landing, FRIDAY)
    assert has_data_files(spark, str(landing / "fx_rates" / f"date={FRIDAY}"))


def test_csv_reader_keeps_raw_strings_by_header_name(spark, tmp_path: Path) -> None:
    landing, _ = _roots(tmp_path)
    _write_employees(landing, FRIDAY)
    df = read_csv_raw(spark, str(landing / "employees" / f"date={FRIDAY}"))
    assert all(isinstance(f.dataType, T.StringType) for f in df.schema.fields)
    jane = df.filter("emp_id = 'E0001'").first()
    assert jane["full_name"] == "Doe, Jane"
    assert jane["hourly_rate_eur"] == "85.50"  # not 85.5: raw text preserved
    assert jane["termination_date"] is None
    assert jane["_source_file"].endswith("part-000.csv")


def test_jsonl_reader_keeps_raw_nested_json_and_full_line(spark, tmp_path: Path) -> None:
    landing, _ = _roots(tmp_path)
    _write_crm_surveys(landing, FRIDAY, with_surveys=False)
    reader = jsonl_reader(("event_id", "client_id", "event_type", "timestamp", "payload"))
    rows = {r["event_id"]: r for r in reader(spark, str(landing / "crm_events")).collect()}
    assert json.loads(rows["EV1"]["payload"]) == CRM_EVENTS[0]["payload"]
    assert json.loads(rows["EV2"]["_raw_record"]) == CRM_EVENTS[1]
    assert rows["EV1"]["timestamp"] == "2026-01-02T10:15:00Z"


def test_json_array_reader_reads_every_element(spark, tmp_path: Path) -> None:
    landing, _ = _roots(tmp_path)
    _write_fx(landing, FRIDAY)
    reader = json_array_reader(("rate_date", "currency_from", "currency_to", "rate"))
    df = reader(spark, str(landing / "fx_rates" / f"date={FRIDAY}"))
    assert df.count() == 6
    assert df.filter("rate IS NULL OR rate_date IS NULL").count() == 0


# ---------------------------------------------------------------------------
# End-to-end Bronze jobs (Delta Lake)
# ---------------------------------------------------------------------------
def test_hr_bronze_metadata_raw_values_and_idempotency(spark, tmp_path: Path) -> None:
    landing, lakehouse = _roots(tmp_path)
    _write_employees(landing, FRIDAY)
    _write_timesheets(spark, landing, FRIDAY)
    kwargs = {"landing_root": str(landing), "lakehouse_root": str(lakehouse)}

    first = ingest_hr.run(spark, FRIDAY, run_id="r1", **kwargs)
    second = ingest_hr.run(spark, FRIDAY, run_id="r2", **kwargs)
    assert first == second == {"employees": 2, "timesheets": 3}

    employees = _bronze(spark, lakehouse, "employees")
    timesheets = _bronze(spark, lakehouse, "timesheets")
    assert employees.count() == 2 and timesheets.count() == 3  # no duplicates after re-run
    for df in (employees, timesheets):
        assert {"_batch_date", "_ingested_at", "_source_file"} <= set(df.columns)
        assert df.filter("_ingested_at IS NULL OR _source_file IS NULL").count() == 0
        assert {r["_batch_date"] for r in df.select("_batch_date").collect()} == {
            date.fromisoformat(FRIDAY)
        }
    assert employees.filter("emp_id = 'E0001'").first()["hourly_rate_eur"] == "85.50"
    assert dict(timesheets.dtypes)["hours"] == "double"  # Parquet native types kept
    assert timesheets.filter("hours > 24 OR project_id IS NULL").count() == 1  # not cleaned

    audit = _audit(spark, lakehouse).filter("layer = 'bronze'")
    assert {r["table_name"] for r in audit.collect()} == {"employees", "timesheets"}
    assert audit.filter("run_id <> 'r2'").count() == 0  # re-run replaced audit rows
    dup = audit.filter("table_name = 'timesheets' AND check_name = 'duplicate_rate_ts_id'")
    assert (dup.first()["failed_count"], dup.first()["status"]) == (1, "WARN")


def test_finance_weekend_fx_and_raw_invoice_values(spark, tmp_path: Path) -> None:
    landing, lakehouse = _roots(tmp_path)
    for day in (FRIDAY, SATURDAY):
        _write_invoices_expenses(landing, day)
    _write_fx(landing, FRIDAY)  # no fx file on Saturday (weekday-only feed)
    kwargs = {"landing_root": str(landing), "lakehouse_root": str(lakehouse)}

    assert ingest_finance.run(spark, FRIDAY, **kwargs) == {
        "fx_rates": 6,
        "invoices": 2,
        "expenses": 2,
    }
    assert ingest_finance.run(spark, SATURDAY, **kwargs)["fx_rates"] == 0

    invoices = {r["inv_id"]: r for r in _bronze(spark, lakehouse, "invoices").collect()}
    assert len(invoices) == 2 and _bronze(spark, lakehouse, "invoices").count() == 4
    assert invoices["INV1"]["issued_at"] == "15.01.2026"  # raw EU date string kept
    assert invoices["INV1"]["paid_at"] is None
    assert float(invoices["INV2"]["amount"]) == -120.5  # credit note kept
    assert json.loads(invoices["INV1"]["_raw_record"]) == INVOICES[0]
    assert _bronze(spark, lakehouse, "fx_rates").count() == 6

    weekend_fx = (
        _audit(spark, lakehouse)
        .filter(f"layer = 'bronze' AND table_name = 'fx_rates' AND batch_date = DATE '{SATURDAY}'")
        .collect()
    )
    assert [(r["check_name"], r["status"]) for r in weekend_fx] == [("non_empty_partition", "PASS")]


def test_missing_weekday_partition_fails_hard_after_audit(spark, tmp_path: Path) -> None:
    landing, lakehouse = _roots(tmp_path)
    _write_invoices_expenses(landing, MONDAY)  # fx_rates missing on a weekday

    with pytest.raises(DQGateFailedError, match="fx_rates.non_empty_partition"):
        ingest_finance.run(spark, MONDAY, landing_root=str(landing), lakehouse_root=str(lakehouse))

    audit = _audit(spark, lakehouse).filter("table_name = 'fx_rates'").first()
    assert (audit["check_name"], audit["status"], audit["severity"]) == (
        "non_empty_partition",
        "FAIL",
        "ERROR",
    )
    # The other datasets were still ingested and audited before the job failed.
    assert _bronze(spark, lakehouse, "invoices").count() == 2


def test_crm_and_surveys_keep_raw_json_and_allow_non_wave_days(spark, tmp_path: Path) -> None:
    landing, lakehouse = _roots(tmp_path)
    _write_crm_surveys(landing, FRIDAY, with_surveys=True)
    _write_crm_surveys(landing, SATURDAY, with_surveys=False)
    kwargs = {"landing_root": str(landing), "lakehouse_root": str(lakehouse)}

    assert ingest_crm_surveys.run(spark, FRIDAY, **kwargs) == {
        "crm_events": 2,
        "employee_surveys": 2,
    }
    assert ingest_crm_surveys.run(spark, SATURDAY, **kwargs) == {
        "crm_events": 2,
        "employee_surveys": 0,
    }

    crm = {r["event_id"]: r for r in _bronze(spark, lakehouse, "crm_events").collect()}
    assert json.loads(crm["EV2"]["payload"]) == CRM_EVENTS[1]["payload"]
    survey = _bronze(spark, lakehouse, "employee_surveys").first()
    assert json.loads(survey["answers"]) == SURVEY["answers"]  # raw nested array kept
    assert survey["enps_score"] == "9"

    statuses = {
        (r["table_name"], r["check_name"], r["status"])
        for r in _audit(spark, lakehouse)
        .filter(f"batch_date = DATE '{SATURDAY}' AND table_name = 'employee_surveys'")
        .collect()
    }
    assert statuses == {("employee_surveys", "non_empty_partition", "PASS")}


def test_reference_full_loads_are_idempotent(spark, tmp_path: Path) -> None:
    landing, lakehouse = _roots(tmp_path)
    _write_reference(landing)
    kwargs = {"landing_root": str(landing), "lakehouse_root": str(lakehouse)}

    ingest_reference.run(spark, FRIDAY, **kwargs)
    counts = ingest_reference.run(spark, MONDAY, **kwargs)  # next day: full overwrite
    assert counts == {"projects": 2, "survey_questions": 10}

    projects = _bronze(spark, lakehouse, "projects")
    assert projects.count() == 2
    assert {r["_batch_date"] for r in projects.collect()} == {date.fromisoformat(MONDAY)}
    assert projects.filter("project_id = 'PRJ_0002'").first()["budget_eur"] == "90000.50"
    questions = _bronze(spark, lakehouse, "survey_questions")
    assert questions.filter("question_id = 'Q01'").first()["scale_max"] == "10"


def test_chunked_splits_days() -> None:
    assert list(chunked(["a", "b", "c", "d", "e"], 2)) == [["a", "b"], ["c", "d"], ["e"]]
    with pytest.raises(ValueError):
        list(chunked(["a"], 0))


def _audit_rows(spark: SparkSession, lakehouse: Path) -> set[tuple]:
    return {
        (r["batch_date"], r["table_name"], r["check_name"], r["status"], r["failed_count"],
         r["total_count"])
        for r in _audit(spark, lakehouse).collect()
    }  # fmt: skip


def test_range_backfill_matches_day_by_day_and_is_idempotent(spark, tmp_path: Path) -> None:
    landing = tmp_path / "landing"
    day_by_day, ranged = tmp_path / "lake_days", tmp_path / "lake_range"
    for day in (FRIDAY, SATURDAY):
        _write_invoices_expenses(landing, day)
    _write_fx(landing, FRIDAY)  # weekend: no fx file

    expected = {
        day: ingest_finance.run(
            spark, day, landing_root=str(landing), lakehouse_root=str(day_by_day)
        )
        for day in (FRIDAY, SATURDAY)
    }
    kwargs = {"landing_root": str(landing), "lakehouse_root": str(ranged)}
    first = ingest_datasets_range(spark, ingest_finance.DATASETS, [FRIDAY, SATURDAY], **kwargs)
    second = ingest_datasets_range(spark, ingest_finance.DATASETS, [FRIDAY, SATURDAY], **kwargs)
    assert first == second == expected

    for table in ("fx_rates", "invoices", "expenses"):
        by_day = {
            r["_batch_date"]: r["count"]
            for r in _bronze(spark, day_by_day, table).groupBy("_batch_date").count().collect()
        }
        by_range = {
            r["_batch_date"]: r["count"]
            for r in _bronze(spark, ranged, table).groupBy("_batch_date").count().collect()
        }
        assert by_range == by_day  # identical rows per day, no duplicates after re-run
    assert _audit_rows(spark, ranged) == _audit_rows(spark, day_by_day)
    assert _audit(spark, ranged).count() == _audit(spark, day_by_day).count()


def test_range_backfill_fails_hard_after_auditing_the_chunk(spark, tmp_path: Path) -> None:
    landing, lakehouse = _roots(tmp_path)
    _write_invoices_expenses(landing, MONDAY)  # fx_rates missing on a weekday

    with pytest.raises(DQGateFailedError, match="fx_rates.non_empty_partition"):
        ingest_datasets_range(
            spark,
            ingest_finance.DATASETS,
            [MONDAY],
            landing_root=str(landing),
            lakehouse_root=str(lakehouse),
        )
    assert _bronze(spark, lakehouse, "invoices").count() == 2
    failed = _audit(spark, lakehouse).filter("status = 'FAIL'").collect()
    assert [(r["table_name"], r["check_name"]) for r in failed] == [
        ("fx_rates", "non_empty_partition")
    ]
