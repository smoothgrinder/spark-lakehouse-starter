"""Tests for `silver_fx_rates_daily` (calendar spine + forward-fill)."""

from __future__ import annotations

from datetime import date
from pathlib import Path

from spark_jobs.common.spark_session import join_path
from spark_jobs.silver.transform_fx_rates import run

PAIRS = [("EUR", "USD"), ("USD", "EUR"), ("EUR", "CZK")]
# 2026-01-02 is a Friday, 03/04 are the weekend, 05 is Monday.
FRIDAY, SATURDAY, SUNDAY, MONDAY = "2026-01-02", "2026-01-03", "2026-01-04", "2026-01-05"


def _write_bronze(spark, lakehouse: Path, days: dict[str, float]) -> None:
    rows = [
        (d, a, b, str(base + i), d, "2026-01-01 00:00:00")
        for d, base in days.items()
        for i, (a, b) in enumerate(PAIRS)
    ]
    df = spark.createDataFrame(
        rows,
        "rate_date string, currency_from string, currency_to string, rate string,"
        " _batch_date string, _ingested_at string",
    ).selectExpr(
        "rate_date",
        "currency_from",
        "currency_to",
        "rate",
        "to_date(_batch_date) as _batch_date",
        "to_timestamp(_ingested_at) as _ingested_at",
    )
    df.write.format("delta").mode("overwrite").save(join_path(str(lakehouse), "bronze", "fx_rates"))


def test_weekend_rates_are_forward_filled(spark, tmp_path: Path) -> None:
    lakehouse = tmp_path / "lakehouse"
    _write_bronze(spark, lakehouse, {FRIDAY: 10.0, MONDAY: 20.0})

    out = run(spark, MONDAY, str(lakehouse), run_id="t1")

    # 4 days (Fri..Mon) x 3 pairs, no NULL rates.
    assert out.count() == 12
    assert out.filter("rate IS NULL").count() == 0

    sat = out.filter(
        f"rate_date = DATE '{SATURDAY}' AND currency_to = 'USD' AND currency_from = 'EUR'"
    )
    sat_row = sat.first()
    assert sat_row["rate"] == 10.0  # Friday's rate carried forward
    assert sat_row["is_forward_filled"] is True

    monday = out.filter(
        f"rate_date = DATE '{MONDAY}' AND currency_from = 'EUR' AND currency_to = 'USD'"
    )
    assert monday.first()["rate"] == 20.0
    assert monday.first()["is_forward_filled"] is False
    assert out.filter("is_forward_filled").count() == 6  # Sat + Sun x 3 pairs


def test_rerun_is_idempotent_and_weekend_batch_works(spark, tmp_path: Path) -> None:
    lakehouse = tmp_path / "lakehouse"
    _write_bronze(spark, lakehouse, {FRIDAY: 10.0})

    run(spark, SUNDAY, str(lakehouse), run_id="a")
    out = run(spark, SUNDAY, str(lakehouse), run_id="b")

    # Fri..Sun x 3 pairs, identical after re-running the same batch.
    assert out.count() == 9
    assert out.agg({"rate_date": "max"}).first()[0] == date(2026, 1, 4)
    assert out.filter("rate IS NULL").count() == 0
