"""Tests for Role B Silver: `silver_projects`, `silver_invoices`, `silver_expenses`.

The first tests run the pure transformation functions on small in-memory DataFrames
(no Delta needed). The last test runs the whole job on Delta tables for one `batch_date`,
twice, to prove idempotency, late-duplicate handling and the DQ audit.
`silver_fx_rates_daily` is only an input here (built by `transform_fx_rates.py`).
"""

from __future__ import annotations

from datetime import date
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from spark_jobs.common.spark_session import join_path
from spark_jobs.silver.transform_invoices_expenses import (
    build_silver_expenses,
    build_silver_invoices,
    build_silver_projects,
    rates_to_eur,
    run,
)

D = date.fromisoformat
EARLIER, BATCH = "2026-01-02", "2026-01-05"


# ---------------------------------------------------------------------------
# Fixture builders
# ---------------------------------------------------------------------------
def _fx(spark: SparkSession) -> DataFrame:
    """A tiny `silver_fx_rates_daily` (same columns as the real table)."""
    rows = [
        (D("2026-01-02"), "USD", "EUR", 0.9),
        (D("2026-01-02"), "CZK", "EUR", 0.04),
        (D("2026-01-02"), "EUR", "USD", 1.1),
        (D("2026-01-05"), "USD", "EUR", 0.8),
        (D("2026-01-05"), "CZK", "EUR", 0.05),
        # 2026-01-06: only EUR -> USD exists, so USD -> EUR must use the inverse (1 / 2.0).
        (D("2026-01-06"), "EUR", "USD", 2.0),
    ]
    return spark.createDataFrame(
        rows, "rate_date date, currency_from string, currency_to string, rate double"
    ).withColumn("is_forward_filled", F.lit(False))


def _bronze(df: DataFrame, source: str) -> DataFrame:
    return (
        df.withColumn("_batch_date", F.to_date("d"))
        .drop("d")
        .select(
            "*",
            F.current_timestamp().alias("_ingested_at"),
            F.concat(F.lit(f"{source}/date="), F.col("_batch_date").cast("string")).alias(
                "_source_file"
            ),
        )
    )


def _projects(spark: SparkSession) -> DataFrame:
    rows = [
        ("PRJ_0001", "CLI_0002", "150000.00", "Active", BATCH),
        ("PRJ_0002", "VIP_CORP_001", "90000.50", "Planned", BATCH),
        (" ", "CLI_0003", "1000", "Active", BATCH),  # missing id -> quarantine
        ("PRJ_0003", "CLI_0003", "abc", "Active", BATCH),  # non-numeric budget -> quarantine
    ]
    df = spark.createDataFrame(
        rows, "project_id string, client_id string, budget_eur string, status string, d string"
    )
    return _bronze(df, "projects")


INVOICE_ROWS = [
    # inv_id, project_id, amount, currency, issued_at, paid_at, _batch_date
    ("INV10", "PRJ_0001", "10.0", "EUR", "2026-01-02", None, EARLIER),  # delivered earlier
    ("INV1", "PRJ_0001", "100.0", "USD", "02.01.2026", None, BATCH),  # EU date, unpaid
    ("INV1", "PRJ_0001", "100.0", "GBP", "02.01.2026", None, BATCH),  # invalid twin loses
    ("INV2", "PRJ_0001", "-50.0", "EUR", "2026-01-02", "05.01.2026", BATCH),  # credit note
    ("INV3", "PRJ_ORPHAN_1", "10.0", "EUR", "2026-01-02", None, BATCH),  # orphan
    ("INV4", "PRJ_0002", "10.0", "EUR", "31.02.2026", None, BATCH),  # impossible date
    ("INV5", "PRJ_0002", "1000", "CZK", "2025-12-31", None, BATCH),  # FX fallback to batch day
    ("INV8", "PRJ_0002", "10.0", "GBP", "2026-01-02", None, BATCH),  # bad currency
    ("INV9", "PRJ_0002", "20.0", "USD", "2026-01-06", "bad", BATCH),  # bad paid_at
    ("INV10", "PRJ_0001", "10.0", "EUR", "2026-01-02", None, BATCH),  # late duplicate
]


def _invoices(spark: SparkSession) -> DataFrame:
    df = spark.createDataFrame(
        INVOICE_ROWS,
        "inv_id string, project_id string, amount string, currency string,"
        " issued_at string, paid_at string, d string",
    ).withColumn("client_id", F.lit("CLI_0002"))
    df = df.withColumn("_raw_record", F.to_json(F.struct("inv_id", "amount", "currency")))
    return _bronze(df, "invoices")


def _expenses(spark: SparkSession, batch: str) -> DataFrame:
    rows = [
        ("EXP6", "40.00", "EUR", "2026-01-02", EARLIER),  # delivered earlier
        ("EXP1", "250.00", "EUR", "2026-01-02", batch),
        ("EXP1", "250.00", "EUR", "2026-01-02", batch),  # exact duplicate
        ("EXP2", "100.00", "USD", "2026-01-02", batch),
        ("EXP2", "100.10", "USD", "2026-01-02", batch),  # near duplicate: higher amount wins
        ("EXP3", "10.00", "USD", "2026-01-03", batch),  # no rate on 01-03 -> batch-day rate
        ("EXP4", "", "EUR", "2026-01-02", batch),  # missing amount
        (None, "5.00", "EUR", "2026-01-02", batch),  # NULL key: never merged ...
        (None, "5.00", "EUR", "2026-01-02", batch),  # ... each row quarantined
        ("EXP6", "40.00", "EUR", "2026-01-02", batch),  # late duplicate
    ]
    df = spark.createDataFrame(
        rows, "exp_id string, amount string, currency string, expense_date string, d string"
    )
    df = df.withColumn("department", F.lit("Data")).withColumn(
        "category", F.lit("Cloud Infrastructure")
    )
    return _bronze(df, "expenses")


def _batch(df: DataFrame, day: str) -> DataFrame:
    return df.filter(F.col("_batch_date") == F.to_date(F.lit(day)))


def _earlier(df: DataFrame, key: str, day: str) -> DataFrame:
    return df.filter(F.col("_batch_date") < F.to_date(F.lit(day))).select(key)


def _reasons(df: DataFrame, key: str) -> list[tuple[str | None, list[str]]]:
    return sorted(((r[key], sorted(r["dq_reasons"])) for r in df.collect()), key=lambda x: str(x))


# ---------------------------------------------------------------------------
# FX helper
# ---------------------------------------------------------------------------
def test_rates_to_eur_uses_direct_pair_then_inverse(spark) -> None:
    rates = {
        (r["rate_date"], r["currency"]): r["rate_to_eur"]
        for r in rates_to_eur(_fx(spark)).collect()
    }
    assert rates[(D("2026-01-02"), "USD")] == 0.9  # direct USD -> EUR wins over 1 / 1.1
    assert rates[(D("2026-01-06"), "USD")] == 0.5  # inverse of EUR -> USD 2.0
    assert all(currency != "EUR" for _, currency in rates)


# ---------------------------------------------------------------------------
# silver_projects
# ---------------------------------------------------------------------------
def test_projects_typed_and_invalid_rows_quarantined(spark) -> None:
    out = build_silver_projects(_projects(spark))
    valid = {r["project_id"]: r for r in out.valid.collect()}
    assert set(valid) == {"PRJ_0001", "PRJ_0002"}
    assert valid["PRJ_0002"]["budget_eur"] == 90000.5
    assert [reasons for _, reasons in _reasons(out.quarantine, "project_id")] == [
        ["invalid_budget_eur"],
        ["missing_project_id"],
    ]
    assert out.source_count == 4 and out.deduplicated == 0


# ---------------------------------------------------------------------------
# silver_invoices
# ---------------------------------------------------------------------------
def test_invoices_dates_credit_notes_fx_orphans_and_reconciliation(spark) -> None:
    bronze = _invoices(spark)
    projects = build_silver_projects(_projects(spark)).valid
    out = build_silver_invoices(
        _batch(bronze, BATCH), projects, _fx(spark), _earlier(bronze, "inv_id", BATCH)
    )
    valid = {r["inv_id"]: r for r in out.valid.collect()}

    assert set(valid) == {"INV1", "INV2", "INV5"}
    assert _reasons(out.quarantine, "inv_id") == [
        ("INV3", ["orphan_project_id"]),
        ("INV4", ["invalid_issued_at"]),
        ("INV8", ["invalid_currency"]),
        ("INV9", ["invalid_paid_at"]),
    ]
    # INV10 was delivered on an earlier day (first delivery wins); INV1's invalid twin lost.
    assert (out.late_duplicates, out.in_batch_duplicates) == (1, 1)
    # Zero silent loss: source = valid + quarantined + deduplicated.
    assert out.source_count == 9
    assert out.source_count == len(valid) + out.quarantine.count() + out.deduplicated

    inv1 = valid["INV1"]  # EU date parsed, USD converted with the rate of the issue date
    assert inv1["issued_date"] == D("2026-01-02") and inv1["issued_at_raw"] == "02.01.2026"
    assert inv1["currency"] == "USD" and abs(inv1["amount_eur"] - 90.0) < 1e-9
    assert inv1["is_paid"] is False and inv1["paid_date"] is None  # unpaid is valid

    inv2 = valid["INV2"]  # credit note kept, negative EUR amount, EU paid_at parsed
    assert inv2["is_credit_note"] is True and inv2["fx_rate"] == 1.0
    assert inv2["amount_eur"] == inv2["net_amount_eur"] == -50.0
    assert inv2["paid_date"] == D("2026-01-05") and inv2["is_paid"] is True

    inv5 = valid["INV5"]  # no rate on 2025-12-31 -> rate of the delivery day (_batch_date)
    assert inv5["fx_rate_date"] == D(BATCH) and abs(inv5["amount_eur"] - 50.0) < 1e-9

    assert out.valid.filter(F.col("amount_eur").isNull()).count() == 0


# ---------------------------------------------------------------------------
# silver_expenses
# ---------------------------------------------------------------------------
def test_expenses_dedup_tie_breaker_fx_and_quarantine(spark) -> None:
    # Batch 2026-01-03 has no FX rate in the fixture, so EXP3 (dated 01-03) cannot convert.
    day = "2026-01-03"
    bronze = _expenses(spark, day)
    out = build_silver_expenses(_batch(bronze, day), _fx(spark), _earlier(bronze, "exp_id", day))
    valid = {r["exp_id"]: r for r in out.valid.collect()}

    assert set(valid) == {"EXP1", "EXP2"}
    assert valid["EXP2"]["amount"] == 100.10  # near duplicate: the higher amount wins
    assert abs(valid["EXP2"]["amount_eur"] - 100.10 * 0.9) < 1e-9
    assert valid["EXP1"]["amount_eur"] == 250.0
    assert _reasons(out.quarantine, "exp_id") == [
        ("EXP3", ["missing_fx_rate"]),
        ("EXP4", ["invalid_amount"]),
        (None, ["missing_exp_id"]),
        (None, ["missing_exp_id"]),
    ]
    assert (out.late_duplicates, out.in_batch_duplicates) == (1, 2)
    assert out.source_count == len(valid) + out.quarantine.count() + out.deduplicated


def test_expenses_dedup_is_deterministic(spark) -> None:
    def pick(df: DataFrame) -> list[tuple[str, float]]:
        batch = _batch(df, BATCH)
        valid = build_silver_expenses(batch, _fx(spark), _earlier(df, "exp_id", BATCH)).valid
        return sorted((r["exp_id"], r["amount"]) for r in valid.collect())

    assert pick(_expenses(spark, BATCH)) == pick(_expenses(spark, BATCH).orderBy(F.rand(7)))


# ---------------------------------------------------------------------------
# End-to-end on Delta (runs in the Spark container)
# ---------------------------------------------------------------------------
def _save(df: DataFrame, lakehouse: Path, *parts: str) -> None:
    writer = df.write.format("delta").mode("overwrite")
    if "_batch_date" in df.columns and parts[0] == "bronze" and parts[1] != "projects":
        writer = writer.partitionBy("_batch_date")
    writer.save(join_path(str(lakehouse), *parts))


def test_run_writes_tables_audits_and_is_idempotent(spark, tmp_path: Path) -> None:
    lakehouse = tmp_path / "lakehouse"
    _save(_projects(spark), lakehouse, "bronze", "projects")
    _save(_invoices(spark), lakehouse, "bronze", "invoices")
    _save(_expenses(spark, BATCH), lakehouse, "bronze", "expenses")
    _save(_fx(spark), lakehouse, "silver", "silver_fx_rates_daily")

    # Invalid rows are quarantined (not failed); a re-run gives identical results.
    first = run(spark, BATCH, lakehouse_root=str(lakehouse), run_id="r1")
    second = run(spark, BATCH, lakehouse_root=str(lakehouse), run_id="r2")
    assert first == second
    assert first["projects"] == 2
    assert (first["invoices_valid"], first["invoices_quarantined"], first["invoices_dedup"]) == (
        3,
        4,
        2,
    )
    # On 2026-01-05 EXP3 (dated 01-03) converts with the batch-day rate, so it is valid here.
    assert (first["expenses_valid"], first["expenses_quarantined"], first["expenses_dedup"]) == (
        3,
        3,
        3,
    )

    def load(*parts: str) -> DataFrame:
        return spark.read.format("delta").load(join_path(str(lakehouse), *parts))

    assert load("silver", "silver_invoices").count() == 3  # partition replaced, not appended
    assert load("silver_quarantine", "invoices").count() == 4
    assert load("silver_quarantine", "expenses").count() == 3

    audit = load("dq", "dq_audit_results").filter("layer = 'silver'")
    assert audit.filter("run_id <> 'r2'").count() == 0  # re-run replaced the audit rows
    assert {r["table_name"] for r in audit.collect()} == {
        "silver_projects",
        "silver_invoices",
        "silver_expenses",
    }
    status = {(r["table_name"], r["check_name"]): r["status"] for r in audit.collect()}
    for table in ("silver_invoices", "silver_expenses"):
        assert status[(table, "reconciliation_no_silent_loss")] == "PASS"
        assert status[(table, "zero_null_amount_eur")] == "PASS"
    assert status[("silver_invoices", "fk_project_id_exists")] == "WARN"  # 1 orphan of 9
    assert audit.filter("status = 'FAIL'").count() == 0
