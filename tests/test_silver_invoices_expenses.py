"""Unit tests for `silver_invoices` and `silver_expenses`."""

from __future__ import annotations

from pathlib import Path

import pytest
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from dq.framework import DQGateFailedError
from spark_jobs.bronze.ingest_finance import (
    EXPENSES_RAW_SCHEMA,
    FX_RATES_RAW_SCHEMA,
    INVOICES_RAW_SCHEMA,
)
from spark_jobs.common.bronze_io import add_metadata, write_daily
from spark_jobs.silver import transform_fx_rates, transform_invoices_expenses

THU, FRI, SAT = "2026-01-01", "2026-01-02", "2026-01-03"
# X -> EUR rates: USD 0.9 / CZK 0.04 on Thursday, USD 0.8 / CZK 0.05 on Friday.
FX = {
    THU: {("USD", "EUR"): 0.9, ("CZK", "EUR"): 0.04},
    FRI: {("USD", "EUR"): 0.8, ("CZK", "EUR"): 0.05},
}


def _bronze(spark: SparkSession, lake: Path, table: str, rows, schema, day: str) -> None:
    df = add_metadata(spark.createDataFrame(rows, schema), day)
    write_daily(df, str(lake / "bronze" / table), day)


def _seed_reference(spark: SparkSession, lake: Path) -> None:
    for day, pairs in FX.items():
        rows = [(day, c_from, c_to, rate) for (c_from, c_to), rate in pairs.items()]
        rows += [(day, c_to, c_from, 1 / rate) for (c_from, c_to), rate in pairs.items()]
        _bronze(spark, lake, "fx_rates", rows, FX_RATES_RAW_SCHEMA, day)
    for day in (THU, FRI, SAT):
        transform_fx_rates.run(spark, day, str(lake), f"fx-{day}")
    spark.createDataFrame([("PRJ_1",), ("PRJ_2",)], "project_id string").write.format("delta").mode(
        "overwrite"
    ).save(str(lake / "silver" / "silver_projects"))


def _load(spark: SparkSession, lake: Path, *parts: str):
    return spark.read.format("delta").load(str(lake.joinpath(*parts)))


def test_invoices_dates_credit_notes_orphans(spark: SparkSession, tmp_path: Path) -> None:
    lake = tmp_path / "lake"
    _seed_reference(spark, lake)
    rows = [
        ("INV-1", "C1", "PRJ_1", 100.0, "EUR", "2026-01-01", "2026-01-20"),
        ("INV-2", "C1", "PRJ_2", 200.0, "USD", "01.01.2026", None),  # EU date, unpaid
        ("INV-3", "C2", "PRJ_1", -50.0, "CZK", "2026-01-01", "05.01.2026"),  # credit note
        ("INV-4", "C2", "PRJ_ORPHAN_9", 10.0, "EUR", "2026-01-01", None),  # orphan
        ("INV-5", "C2", "PRJ_1", 10.0, "EUR", "2026/01/01", None),  # unparsable date
    ]
    _bronze(spark, lake, "invoices", rows, INVOICES_RAW_SCHEMA, THU)

    transform_invoices_expenses.run(spark, THU, str(lake), "r1")
    transform_invoices_expenses.run(spark, THU, str(lake), "r2")  # idempotent re-run

    valid = {r["inv_id"]: r for r in _load(spark, lake, "silver", "silver_invoices").collect()}
    assert set(valid) == {"INV-1", "INV-2", "INV-3"}
    assert valid["INV-1"]["amount_eur"] == 100.0 and valid["INV-1"]["is_paid"]
    assert str(valid["INV-2"]["issued_date"]) == THU
    assert valid["INV-2"]["paid_date"] is None and not valid["INV-2"]["is_paid"]
    assert valid["INV-2"]["amount_eur"] == pytest.approx(180.0)
    assert valid["INV-3"]["is_credit_note"]
    assert valid["INV-3"]["amount_eur"] == pytest.approx(-2.0)
    assert valid["INV-3"]["net_amount_eur"] == valid["INV-3"]["amount_eur"]
    assert str(valid["INV-3"]["paid_date"]) == "2026-01-05"
    assert valid["INV-3"]["issued_at"] == "2026-01-01"  # raw string kept

    quarantine = {
        r["inv_id"]: r["dq_reasons"]
        for r in _load(spark, lake, "silver_quarantine", "invoices").collect()
    }
    assert quarantine == {"INV-4": ["orphan_project_id"], "INV-5": ["unparsable_issued_at"]}

    audit = _load(spark, lake, "dq", "dq_audit_results").filter("table_name = 'silver_invoices'")
    assert audit.filter("status = 'FAIL'").count() == 0
    assert audit.select("run_id").distinct().collect()[0]["run_id"] == "r2"


def test_expenses_dedup_and_weekend_fx(spark: SparkSession, tmp_path: Path) -> None:
    lake = tmp_path / "lake"
    _seed_reference(spark, lake)
    rows = [
        ("EXP-1", "Data", "Training", 10.0, "EUR", SAT),
        ("EXP-1", "Data", "Training", 12.0, "EUR", SAT),  # near-duplicate, higher -> dropped
        ("EXP-1", "Data", "Training", 10.0, "EUR", SAT),  # exact duplicate
        ("EXP-2", "Sales", "Hardware", 5.0, "USD", SAT),  # Saturday -> Friday rate 0.8
        ("EXP-3", "Sales", "Snacks", 5.0, "EUR", SAT),  # unknown category
        ("EXP-4", "Sales", "Hardware", 0.0, "EUR", SAT),  # non-positive
    ]
    _bronze(spark, lake, "expenses", rows, EXPENSES_RAW_SCHEMA, SAT)

    out = transform_invoices_expenses.run(spark, SAT, str(lake), "r1")
    assert set(out) == {"silver_expenses"}  # no invoices for SAT

    valid = {r["exp_id"]: r for r in _load(spark, lake, "silver", "silver_expenses").collect()}
    assert set(valid) == {"EXP-1", "EXP-2"}
    assert valid["EXP-1"]["amount"] == 10.0 and valid["EXP-1"]["_duplicate_count"] == 3
    assert valid["EXP-2"]["amount_eur"] == pytest.approx(4.0)
    assert valid["EXP-2"]["fx_rate_to_eur"] == pytest.approx(0.8)

    quarantine = _load(spark, lake, "silver_quarantine", "expenses")
    reasons = {r["exp_id"]: r["dq_reasons"] for r in quarantine.collect()}
    assert reasons == {"EXP-3": ["unknown_category"], "EXP-4": ["amount_non_positive"]}


def test_missing_fx_rate_fails_gate(spark: SparkSession, tmp_path: Path) -> None:
    lake = tmp_path / "lake"
    _seed_reference(spark, lake)
    day = "2025-12-31"  # before the first FX date -> no rate
    rows = [("EXP-9", "Data", "Training", 10.0, "USD", day)]
    _bronze(spark, lake, "expenses", rows, EXPENSES_RAW_SCHEMA, day)

    with pytest.raises(DQGateFailedError):
        transform_invoices_expenses.run(spark, day, str(lake), "r1")
    audit = _load(spark, lake, "dq", "dq_audit_results")
    failed = audit.filter((F.col("status") == "FAIL") & (F.col("table_name") == "silver_expenses"))
    assert [r["check_name"] for r in failed.collect()] == ["zero_null_amount_eur"]
