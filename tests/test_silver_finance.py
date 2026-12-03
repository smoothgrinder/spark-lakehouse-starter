"""Unit tests for the Finance Silver jobs (`silver_fx_rates_daily`)."""

from __future__ import annotations

from datetime import date
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from spark_jobs.bronze.ingest_finance import FX_RATES_RAW_SCHEMA
from spark_jobs.common.bronze_io import add_metadata, write_daily
from spark_jobs.silver import transform_fx_rates

# 2026-01-01 is a Thursday: Thu, Fri, (Sat, Sun without files), Mon.
THU, FRI, SAT, SUN, MON = (f"2026-01-0{d}" for d in range(1, 6))
PAIRS = [
    ("EUR", "USD"),
    ("USD", "EUR"),
    ("EUR", "CZK"),
    ("CZK", "EUR"),
    ("USD", "CZK"),
    ("CZK", "USD"),
]


def _seed_fx(spark: SparkSession, lake: Path, day: str, base: float) -> None:
    rows = [(day, c_from, c_to, base + i) for i, (c_from, c_to) in enumerate(PAIRS)]
    df = add_metadata(spark.createDataFrame(rows, FX_RATES_RAW_SCHEMA), day)
    write_daily(df, str(lake / "bronze" / "fx_rates"), day)


def _silver_fx(spark: SparkSession, lake: Path):
    return spark.read.format("delta").load(str(lake / "silver" / "silver_fx_rates_daily"))


def test_fx_weekend_forward_fill_and_idempotency(spark: SparkSession, tmp_path: Path) -> None:
    lake = tmp_path / "lake"
    _seed_fx(spark, lake, THU, 1.0)
    _seed_fx(spark, lake, FRI, 2.0)
    _seed_fx(spark, lake, MON, 3.0)

    # Nothing before the first Bronze date.
    assert transform_fx_rates.run(spark, "2025-12-31", str(lake), "t") is None

    for day in (THU, FRI, SAT, SUN, MON):
        transform_fx_rates.run(spark, day, str(lake), f"run-{day}")
    transform_fx_rates.run(spark, SAT, str(lake), "rerun")  # idempotent re-run

    silver = _silver_fx(spark, lake)
    assert silver.count() == 5 * 6
    assert silver.filter(F.col("rate").isNull()).count() == 0
    assert (
        silver.groupBy("rate_date", "currency_from", "currency_to")
        .count()
        .filter("count > 1")
        .count()
        == 0
    )

    eur_usd = {
        r["rate_date"]: (r["rate"], r["is_filled"], r["source_rate_date"])
        for r in silver.filter("currency_from = 'EUR' AND currency_to = 'USD'").collect()
    }
    fri = date.fromisoformat(FRI)
    assert eur_usd[date.fromisoformat(FRI)] == (2.0, False, fri)
    assert eur_usd[date.fromisoformat(SAT)] == (2.0, True, fri)
    assert eur_usd[date.fromisoformat(SUN)] == (2.0, True, fri)
    assert eur_usd[date.fromisoformat(MON)][:2] == (3.0, False)

    # Partitioned by `_batch_date`, which equals `rate_date`.
    assert silver.filter(F.col("_batch_date") != F.col("rate_date")).count() == 0

    audit = spark.read.format("delta").load(str(lake / "dq" / "dq_audit_results"))
    fx_audit = audit.filter("table_name = 'silver_fx_rates_daily'")
    assert fx_audit.filter("status = 'FAIL'").count() == 0
    # One set of checks per batch date (re-run replaced, not appended).
    assert fx_audit.filter(F.col("batch_date") == F.to_date(F.lit(SAT))).count() == 6


def test_fx_bronze_duplicates_prefer_non_null_rate(spark: SparkSession, tmp_path: Path) -> None:
    lake = tmp_path / "lake"
    rows = [(THU, c_from, c_to, 1.5) for c_from, c_to in PAIRS] + [
        (THU, "EUR", "USD", None),  # duplicate with a NULL rate must not win
    ]
    df = add_metadata(spark.createDataFrame(rows, FX_RATES_RAW_SCHEMA), THU)
    write_daily(df, str(lake / "bronze" / "fx_rates"), THU)

    out = transform_fx_rates.run(spark, THU, str(lake), "t")
    assert out is not None
    silver = _silver_fx(spark, lake)
    assert silver.count() == 6
    assert silver.filter(F.col("rate") != 1.5).count() == 0
