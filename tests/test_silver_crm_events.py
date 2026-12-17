"""Tests for Silver CRM events transformation (`silver_crm_events` + quarantine)."""

from __future__ import annotations

import json
from pathlib import Path

import pytest
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StringType, StructField, StructType

from dq.framework import DQCheckResult, DQGateFailedError, enforce_dq_gate
from spark_jobs.common.bronze_io import add_metadata, write_daily
from spark_jobs.silver import transform_crm_events

D1 = "2026-01-01"
D2 = "2026-01-02"

CRM_SCHEMA = StructType(
    [
        StructField("event_id", StringType(), True),
        StructField("client_id", StringType(), True),
        StructField("event_type", StringType(), True),
        StructField("timestamp", StringType(), True),
        StructField("payload", StringType(), True),
    ]
)

CLIENTS_SCHEMA = StructType(
    [
        StructField("client_id", StringType(), True),
        StructField("client_name", StringType(), True),
        StructField("tier", StringType(), True),
    ]
)


def _seed_silver_clients(spark: SparkSession, lake: Path) -> None:
    df = spark.createDataFrame(
        [
            ("VIP_CORP_001", "VIP Corporation", "Enterprise"),
            ("CLI_0002", "Acme Industries", "Gold"),
        ],
        CLIENTS_SCHEMA,
    )
    df.write.format("delta").mode("overwrite").save(str(lake / "silver" / "silver_clients"))


def _seed_bronze_events(
    spark: SparkSession, lake: Path, batch_date: str, rows: list[tuple]
) -> None:
    df = add_metadata(spark.createDataFrame(rows, CRM_SCHEMA), batch_date)
    write_daily(df, str(lake / "bronze" / "crm_events"), batch_date)


def _sample_rows() -> list[tuple]:
    return [
        # Skewed VIP account across all 5 event types + 1 duplicate event_id
        (
            "EVT_1",
            "VIP_CORP_001",
            "api_call",
            "2026-01-01T10:00:00Z",
            json.dumps({"endpoint": "/v1/jobs", "latency_ms": 142.5, "status_code": 200}),
        ),
        (
            "EVT_1",
            "VIP_CORP_001",
            "api_call",
            "2026-01-01T10:00:00Z",
            json.dumps({"endpoint": "/v1/jobs", "latency_ms": 142.5, "status_code": 200}),
        ),
        (
            "EVT_2",
            "VIP_CORP_001",
            "support_ticket",
            "2026-01-01T11:00:00Z",
            json.dumps({"ticket_id": "T-10", "severity": "critical"}),
        ),
        (
            "EVT_3",
            "VIP_CORP_001",
            "contract_renewal",
            "2026-01-01T12:00:00Z",
            json.dumps({"arr_delta_eur": 35000.0, "term_months": 12}),
        ),
        (
            "EVT_4",
            "CLI_0002",
            "page_view",
            "2026-01-01T13:00:00Z",
            json.dumps({"page": "/dashboard"}),
        ),
        (
            "EVT_5",
            "CLI_0002",
            "meeting_logged",
            "2026-01-01T14:00:00Z",
            json.dumps({"duration_min": 45}),
        ),
        # Invalid / orphan records for quarantine
        ("EVT_BAD_CLIENT", "UNKNOWN_CLI", "page_view", "2026-01-01T15:00:00Z", '{"page": "/x"}'),
        ("EVT_BAD_TYPE", "CLI_0002", "unknown_event", "2026-01-01T15:05:00Z", '{"k": "v"}'),
        ("EVT_BAD_TS", "CLI_0002", "page_view", "not-a-timestamp", '{"page": "/x"}'),
        ("EVT_BAD_JSON", "CLI_0002", "page_view", "2026-01-01T15:10:00Z", "{bad-json"),
    ]


@pytest.mark.parametrize("skew_strategy", ["broadcast", "salted", "aqe", "baseline"])
def test_crm_events_enrichment_quarantine_and_skew_strategies(
    spark: SparkSession, tmp_path: Path, skew_strategy: str
) -> None:
    lake = tmp_path / "lake"
    _seed_silver_clients(spark, lake)
    _seed_bronze_events(spark, lake, D1, _sample_rows())

    transform_crm_events.run(spark, D1, str(lake), run_id="t1", skew_strategy=skew_strategy)
    transform_crm_events.run(spark, D1, str(lake), run_id="t2", skew_strategy=skew_strategy)

    valid = spark.read.format("delta").load(str(lake / "silver" / "silver_crm_events"))
    quarantine = spark.read.format("delta").load(str(lake / "silver_quarantine" / "crm_events"))

    assert valid.count() == 5
    rows = {r["event_id"]: r for r in valid.collect()}
    assert rows["EVT_1"]["_duplicate_count"] == 2
    assert rows["EVT_1"]["client_tier"] == "Enterprise"
    assert rows["EVT_1"]["api_latency_ms"] == 142.5
    assert rows["EVT_1"]["event_timestamp"] is not None
    assert str(rows["EVT_1"]["event_date"]) == D1
    assert rows["EVT_2"]["is_critical_ticket"] is True
    assert rows["EVT_3"]["arr_delta_eur"] == 35000.0
    assert rows["EVT_4"]["client_tier"] == "Gold"
    assert rows["EVT_4"]["page_path"] == "/dashboard"
    assert rows["EVT_5"]["meeting_duration_min"] == 45
    assert json.loads(rows["EVT_1"]["payload_raw"])["status_code"] == 200

    reasons = {r["event_id"]: r["dq_reasons"] for r in quarantine.collect()}
    assert reasons == {
        "EVT_BAD_CLIENT": ["unknown_client_id"],
        "EVT_BAD_TYPE": ["invalid_event_type"],
        "EVT_BAD_TS": ["invalid_timestamp"],
        "EVT_BAD_JSON": ["invalid_payload_json"],
    }

    audit = spark.read.format("delta").load(str(lake / "dq" / "dq_audit_results"))
    status = {
        r["check_name"]: r["status"]
        for r in audit.filter("table_name = 'silver_crm_events'").collect()
    }
    assert status["row_reconciliation"] == "PASS"
    assert status["unique_event_id"] == "PASS"
    assert status["not_null_event_id"] == "PASS"
    assert status["not_null_client_tier"] == "PASS"
    assert status["quarantine_ratio"] == "WARN"  # 4 of 9 kept rows quarantined


def test_crm_events_preserves_other_days_and_skips_missing_day(
    spark: SparkSession, tmp_path: Path
) -> None:
    lake = tmp_path / "lake"
    _seed_silver_clients(spark, lake)
    _seed_bronze_events(spark, lake, D1, _sample_rows()[:3])
    _seed_bronze_events(
        spark,
        lake,
        D2,
        [("EVT_D2", "CLI_0002", "page_view", "2026-01-02T09:00:00Z", '{"page": "/home"}')],
    )

    transform_crm_events.run(spark, D1, str(lake), run_id="d1")
    transform_crm_events.run(spark, D2, str(lake), run_id="d2")
    transform_crm_events.run(spark, D1, str(lake), run_id="d1-rerun")

    valid = spark.read.format("delta").load(str(lake / "silver" / "silver_crm_events"))
    assert valid.count() == 3
    assert valid.filter(F.col("_batch_date") == F.lit(D2)).count() == 1
    assert transform_crm_events.run(spark, "2026-01-03", str(lake), run_id="d3") is None


def test_hard_failure_raises_gate() -> None:
    from datetime import date, datetime, timezone

    bad = DQCheckResult(
        run_id="r1",
        batch_date=date(2026, 1, 1),
        layer="silver",
        table_name="silver_crm_events",
        check_name="unique_event_id",
        severity="ERROR",
        status="FAIL",
        failed_count=1,
        total_count=10,
        checked_at=datetime.now(timezone.utc),
    )
    with pytest.raises(DQGateFailedError):
        enforce_dq_gate([bad])
