"""Tests for `silver_crm_events` (typed payloads, quarantine, skew strategies, idempotency)."""

from __future__ import annotations

import json
from pathlib import Path

import pytest

from spark_jobs.common.spark_session import join_path
from spark_jobs.silver.transform_crm_events import transform_crm_events

BATCH = "2026-01-05"
BRONZE_SCHEMA = (
    "event_id string, client_id string, event_type string, timestamp string, payload string,"
    " _source_file string, _batch_date string, _ingested_at string"
)


def _event(event_id, client_id, event_type, ts, payload, ingested="2026-01-05 10:00:00"):
    return (
        event_id,
        client_id,
        event_type,
        ts,
        json.dumps(payload) if isinstance(payload, dict) else payload,
        "f.jsonl",
        BATCH,
        ingested,
    )


def _setup(spark, root: Path, events: list[tuple]) -> str:
    lakehouse = str(root / "lakehouse")
    df = spark.createDataFrame(events, BRONZE_SCHEMA).selectExpr(
        "event_id",
        "client_id",
        "event_type",
        "timestamp",
        "payload",
        "_source_file",
        "to_date(_batch_date) as _batch_date",
        "to_timestamp(_ingested_at) as _ingested_at",
    )
    df.write.format("delta").mode("overwrite").save(join_path(lakehouse, "bronze", "crm_events"))
    spark.createDataFrame(
        [("VIP_CORP_001", "VIP", "Enterprise"), ("CLI_0002", "Acme", "Gold")],
        "client_id string, client_name string, tier string",
    ).write.format("delta").mode("overwrite").save(join_path(lakehouse, "silver", "silver_clients"))
    return lakehouse


EVENTS = [
    _event(
        "E1",
        "VIP_CORP_001",
        "api_call",
        "2026-01-05T08:00:00Z",
        {"endpoint": "/v1/x", "status_code": 200, "latency_ms": 123, "region": "eu"},
    ),
    _event(
        "E2",
        "VIP_CORP_001",
        "support_ticket",
        "2026-01-05T09:00:00Z",
        {"ticket_id": "T1", "severity": "critical", "module": "api", "sla_hours": 4},
    ),
    _event(
        "E3",
        "CLI_0002",
        "support_ticket",
        "2026-01-05T09:30:00Z",
        {"ticket_id": "T2", "severity": "low", "module": "api", "sla_hours": 24},
    ),
    _event(
        "E4",
        "CLI_0002",
        "contract_renewal",
        "2026-01-05T10:00:00Z",
        {"opportunity_id": "O1", "stage": "proposal", "arr_delta_eur": -1500.5, "probability": 0.8},
    ),
    _event(
        "E5",
        "CLI_0002",
        "page_view",
        "2026-01-05T11:00:00Z",
        {"path": "/a", "referrer": "ads", "duration_sec": 30, "device": "desktop"},
    ),
    _event(
        "E6",
        "CLI_0002",
        "meeting_logged",
        "2026-01-05T12:00:00Z",
        {"meeting_type": "qbr", "attendees_count": 5, "outcome": "ok", "next_step_days": 7},
    ),
    # duplicate of E1 (older ingestion loses)
    _event(
        "E1",
        "VIP_CORP_001",
        "api_call",
        "2026-01-05T08:00:00Z",
        {"endpoint": "/v1/x", "status_code": 500, "latency_ms": 999, "region": "eu"},
        ingested="2026-01-05 09:00:00",
    ),
    # three kinds of bad rows, one with TWO reasons
    _event("B1", "CLI_0002", "fax_machine", "2026-01-05T13:00:00Z", {"a": 1}),
    _event("B2", "CLI_0002", "page_view", "not-a-timestamp", {"path": "/b"}),
    _event("B3", "GHOST_CLIENT", "page_view", "garbage", {"path": "/c"}),
]


@pytest.mark.parametrize("strategy", ["broadcast", "baseline"])
def test_typed_payloads_quarantine_and_dedup(spark, tmp_path: Path, strategy: str) -> None:
    lakehouse = _setup(spark, tmp_path, EVENTS)
    counts = transform_crm_events(spark, BATCH, lakehouse, "t", skew_strategy=strategy)

    assert counts == {"source": 10, "valid": 6, "quarantined": 3, "deduplicated": 1}

    silver = spark.read.format("delta").load(join_path(lakehouse, "silver", "silver_crm_events"))
    rows = {r["event_id"]: r for r in silver.collect()}
    assert set(rows) == {"E1", "E2", "E3", "E4", "E5", "E6"}
    assert rows["E1"]["api_latency_ms"] == 123.0  # newest ingestion kept
    assert rows["E1"]["client_tier"] == "Enterprise"
    assert rows["E1"]["event_date"].isoformat() == BATCH
    assert rows["E2"]["is_critical_ticket"] is True and rows["E2"]["ticket_priority"] == "critical"
    assert rows["E3"]["is_critical_ticket"] is False
    assert rows["E4"]["arr_delta_eur"] == -1500.5
    assert rows["E5"]["is_critical_ticket"] is None  # not a ticket
    assert rows["E5"]["api_latency_ms"] is None  # not an api_call
    assert "latency_ms" in rows["E1"]["payload_raw"]

    quarantine = spark.read.format("delta").load(
        join_path(lakehouse, "silver_quarantine", "crm_events")
    )
    reasons = {r["event_id"]: set(r["dq_reasons"]) for r in quarantine.collect()}
    assert reasons == {
        "B1": {"unknown_event_type"},
        "B2": {"unparseable_timestamp"},
        "B3": {"unparseable_timestamp", "unknown_client_id"},
    }


def test_rerun_is_idempotent_and_audited(spark, tmp_path: Path) -> None:
    lakehouse = _setup(spark, tmp_path, EVENTS)
    first = transform_crm_events(spark, BATCH, lakehouse, "run-1")
    second = transform_crm_events(spark, BATCH, lakehouse, "run-2")
    assert first == second

    silver = spark.read.format("delta").load(join_path(lakehouse, "silver", "silver_crm_events"))
    quarantine = spark.read.format("delta").load(
        join_path(lakehouse, "silver_quarantine", "crm_events")
    )
    assert silver.count() == 6 and quarantine.count() == 3

    audit = spark.read.format("delta").load(join_path(lakehouse, "dq", "dq_audit_results"))
    recon = audit.filter("table_name = 'silver_crm_events' AND check_name LIKE 'reconciliation%'")
    assert recon.filter("status != 'PASS'").count() == 0
    assert audit.filter("table_name = 'silver_crm_events' AND status = 'FAIL'").count() == 0


def test_unknown_skew_strategy_is_rejected(spark, tmp_path: Path) -> None:
    lakehouse = _setup(spark, tmp_path, EVENTS)
    with pytest.raises(ValueError, match="skew strategy"):
        transform_crm_events(spark, BATCH, lakehouse, "t", skew_strategy="magic")
