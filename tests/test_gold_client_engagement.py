"""Unit tests for `gold_client_engagement`."""

from __future__ import annotations

from datetime import date
from pathlib import Path

import pytest
from pyspark.sql import SparkSession

from spark_jobs.gold import build_client_engagement as gce

D1, D2, D3 = date(2026, 1, 5), date(2026, 1, 6), date(2026, 1, 20)
SCHEMA = (
    "client_id string, client_tier string, event_type string, event_date date, "
    "api_latency_ms double, is_critical_ticket boolean, arr_delta_eur double"
)


@pytest.fixture()
def events(spark: SparkSession):
    vip = ("VIP_CORP_001", "Enterprise")
    return spark.createDataFrame(
        [
            (*vip, "api_call", D1, 100.0, None, None),
            (*vip, "api_call", D1, 201.0, None, None),
            (*vip, "api_call", D1, 300.0, None, None),
            (*vip, "support_ticket", D1, None, True, None),
            (*vip, "support_ticket", D1, None, False, None),
            (*vip, "support_ticket", D1, None, True, None),
            (*vip, "api_call", D2, 50.0, None, None),  # next day: its own row
            ("CLI_0002", "Silver", "contract_renewal", D1, None, None, 1000.555),
            ("CLI_0002", "Silver", "contract_renewal", D1, None, None, -250.0),
            ("CLI_0002", "Silver", "page_view", D1, None, None, None),
            ("CLI_0002", "Silver", "page_view", D3, None, None, None),  # after batch date
        ],
        SCHEMA,
    )


def _rows(df):
    return {(r["client_id"], r["event_type"], r["event_date"]): r for r in df.collect()}


def test_metrics_per_grain(events):
    rows = _rows(gce.build(events))
    api = rows[("VIP_CORP_001", "api_call", D1)]
    assert api["event_count"] == 3
    assert api["avg_api_latency_ms"] == pytest.approx(200.33)
    assert api["critical_ticket_count"] == 0
    assert api["pipeline_arr_delta_eur"] == 0.0

    tickets = rows[("VIP_CORP_001", "support_ticket", D1)]
    assert tickets["event_count"] == 3
    assert tickets["critical_ticket_count"] == 2
    assert tickets["avg_api_latency_ms"] is None  # no latency outside api_call

    renewals = rows[("CLI_0002", "contract_renewal", D1)]
    assert renewals["pipeline_arr_delta_eur"] == pytest.approx(750.56)
    assert renewals["client_tier"] == "Silver"

    assert rows[("VIP_CORP_001", "api_call", D2)]["event_count"] == 1
    # Every event is counted exactly once.
    assert sum(r["event_count"] for r in rows.values()) == events.count()


def test_run_is_idempotent_and_respects_as_of_date(spark, events, tmp_path: Path):
    lake = str(tmp_path)
    events.write.format("delta").save(f"{lake}/silver/silver_crm_events")

    gce.run(spark, "2026-01-14", lake, run_id="r1")
    gce.run(spark, "2026-01-14", lake, run_id="r2")
    out = spark.read.format("delta").load(f"{lake}/gold/{gce.TABLE_NAME}")
    assert out.agg({"event_count": "sum"}).collect()[0][0] == 10  # the Jan 20 event is excluded
    assert {r["_run_id"] for r in out.collect()} == {"r2"}
    assert out.groupBy(*gce.GRAIN).count().filter("count > 1").count() == 0
    assert list(out.columns) == [*gce.OUTPUT_COLUMNS, "_as_of_date", "_run_id", "_gold_updated_at"]
