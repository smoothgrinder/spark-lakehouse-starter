"""Tests for `scripts/check_idempotency.py` (snapshot + compare)."""

from __future__ import annotations

import json
from datetime import date, datetime
from pathlib import Path

from pyspark.sql import SparkSession

from scripts.check_idempotency import compare, is_volatile, main, take_snapshot
from spark_jobs.common.spark_session import join_path

AUDIT_SCHEMA = (
    "run_id string, batch_date date, layer string, table_name string, check_name string, "
    "severity string, status string, failed_count long, total_count long, checked_at timestamp"
)


def _write_lakehouse(spark: SparkSession, root: str, *, run: int, amount: float = 10.0) -> None:
    """One Bronze, Silver and Gold table plus one audit run; `run` changes only volatile data."""
    ts = datetime(2026, 12, 5, 10, run)
    spark.createDataFrame(
        [("a", amount, date(2026, 7, 18), ts), ("b", 2.5, date(2026, 7, 19), ts)],
        "id string, amount double, _batch_date date, _ingested_at timestamp",
    ).write.format("delta").mode("overwrite").save(join_path(root, "bronze", "things"))
    spark.createDataFrame(
        [("a", amount, date(2026, 7, 18), ts)],
        "id string, amount double, _batch_date date, _silver_updated_at timestamp",
    ).write.format("delta").mode("overwrite").save(join_path(root, "silver", "silver_things"))
    spark.createDataFrame(
        [("2026-07", amount, ts)], "year_month string, total double, _gold_updated_at timestamp"
    ).write.format("delta").mode("overwrite").save(join_path(root, "gold", "gold_things"))
    spark.createDataFrame(
        [
            (
                f"run-{run}",
                date(2026, 7, 19),
                "gold",
                "gold_things",
                "not_null",
                "ERROR",
                "PASS",
                0,
                1,
                ts,
            ),
        ],
        AUDIT_SCHEMA,
    ).write.format("delta").mode("append").save(join_path(root, "dq", "dq_audit_results"))


def test_volatile_columns() -> None:
    assert is_volatile("_ingested_at")
    assert is_volatile("_gold_updated_at")
    assert is_volatile("run_id")
    assert not is_volatile("issued_at")
    assert not is_volatile("_batch_date")
    assert not is_volatile("_source_file")


def test_rerun_with_same_data_is_identical(spark: SparkSession, tmp_path: Path) -> None:
    root = str(tmp_path / "lakehouse")
    _write_lakehouse(spark, root, run=1)
    before = take_snapshot(spark, root, None, None)
    _write_lakehouse(spark, root, run=2)  # new timestamps and run_id, same business data
    after = take_snapshot(spark, root, None, None)

    assert set(before["tables"]) == {"bronze/things", "silver/silver_things", "gold/gold_things"}
    assert before["tables"]["bronze/things"]["rows"] == 2
    assert compare(before, after) == []
    assert after["audit"]["rows_total"] == 2  # audit is append-only
    assert after["audit"]["latest_status_counts"] == {"gold:PASS": 1}


def test_changed_content_and_range_filter(spark: SparkSession, tmp_path: Path) -> None:
    root = str(tmp_path / "lakehouse")
    _write_lakehouse(spark, root, run=1)
    before = take_snapshot(spark, root, None, None)
    _write_lakehouse(spark, root, run=2, amount=11.0)
    after = take_snapshot(spark, root, None, None)

    diffs = compare(before, after)
    assert any(d.startswith("bronze/things: same rows (2) but content changed") for d in diffs)
    assert any(d.startswith("gold/gold_things") for d in diffs)
    one_day = take_snapshot(spark, root, "2026-07-19", "2026-07-19")
    assert one_day["tables"]["bronze/things"]["rows"] == 1
    assert one_day["tables"]["gold/gold_things"]["rows"] == 1  # no _batch_date -> whole table


def test_compare_cli_exit_codes(tmp_path: Path, capsys) -> None:
    snap = {
        "start": None,
        "end": None,
        "tables": {"gold/x": {"rows": 3, "fingerprint": "42", "columns": 2}},
        "audit": {"latest_status_counts": {"gold:PASS": 2}, "rows_total": 2},
    }
    changed = json.loads(json.dumps(snap))
    changed["audit"]["latest_status_counts"] = {"gold:PASS": 1, "gold:FAIL": 1}
    (tmp_path / "a.json").write_text(json.dumps(snap), encoding="utf-8")
    (tmp_path / "b.json").write_text(json.dumps(changed), encoding="utf-8")

    assert (
        main(["compare", "--before", str(tmp_path / "a.json"), "--after", str(tmp_path / "a.json")])
        == 0
    )
    assert "RESULT: ALL OK" in capsys.readouterr().out
    assert (
        main(["compare", "--before", str(tmp_path / "a.json"), "--after", str(tmp_path / "b.json")])
        == 1
    )
    assert "gold:FAIL 0 -> 1" in capsys.readouterr().out
