"""Unit tests for `gold_employee_churn_features` (point-in-time, no leakage)."""

from __future__ import annotations

from datetime import date, datetime
from pathlib import Path

import pytest
from pyspark.sql import SparkSession

from spark_jobs.gold import build_employee_churn_features as gcf

SNAP = "2026-01-17"
OPEN_END = date(9999, 12, 31)
SCD2_SCHEMA = (
    "emp_id string, department string, seniority_level string, work_mode string, "
    "distance_km double, manager_id string, hourly_rate_eur double, hire_date date, "
    "last_promotion_date date, is_active boolean, termination_date date, "
    "valid_from date, valid_to date"
)


@pytest.fixture()
def frames(spark: SparkSession):
    hire, promo = date(2022, 1, 17), date(2025, 7, 17)
    jan1 = date(2026, 1, 1)

    def v(emp, dept, rate, active, term, start, end, level="Senior", promoted=promo):
        return (
            emp,
            dept,
            level,
            "Hybrid",
            10.0,
            "M1",
            rate,
            hire,
            promoted,
            active,
            term,
            start,
            end,
        )

    scd2 = spark.createDataFrame(
        [
            # E1 moves to Engineering with a raise AFTER the snapshot: features keep Data / 60.
            v("E1", "Data", 60.0, True, None, jan1, date(2026, 2, 1)),
            v("E1", "Engineering", 80.0, True, None, date(2026, 2, 1), OPEN_END),
            # E2 leaves on 2026-03-01, inside the 90-day window (snapshot + 90 = 2026-04-17).
            v("E2", "Data", 40.0, True, None, jan1, date(2026, 3, 1)),
            v("E2", "Data", 40.0, False, date(2026, 3, 1), date(2026, 3, 1), OPEN_END),
            # E3 leaves on 2026-06-01, after the window.
            v("E3", "Data", 50.0, True, None, jan1, date(2026, 6, 1)),
            v("E3", "Data", 50.0, False, date(2026, 6, 1), date(2026, 6, 1), OPEN_END),
            # E4 left before the snapshot: not in the population.
            v("E4", "Data", 45.0, True, None, jan1, date(2026, 1, 10)),
            v("E4", "Data", 45.0, False, date(2026, 1, 10), date(2026, 1, 10), OPEN_END),
            # E5 never promoted, hired exactly 2 years before the snapshot.
            (
                "E5",
                "Engineering",
                "Junior",
                "Remote",
                3.0,
                "M2",
                30.0,
                date(2024, 1, 17),
                None,
                True,
                None,
                jan1,
                OPEN_END,
            ),
        ],  # fmt: skip
        SCD2_SCHEMA,
    )
    timesheets = spark.createDataFrame(
        [
            ("E1", date(2026, 1, 10), 4.0),  # Saturday
            ("E1", date(2026, 1, 12), 8.0),
            ("E1", date(2026, 1, 12), 2.0),  # same day, second project
            ("E1", date(2026, 1, 20), 10.0),  # after the snapshot: ignored
        ],
        "emp_id string, work_date date, hours double",
    )
    responses = spark.createDataFrame(
        [
            ("S1", "E1", datetime(2026, 1, 12, 12, 0), 9),
            ("S9", "E1", datetime(2026, 1, 20, 12, 0), 0),  # after the snapshot: ignored
            ("S2", "E2", datetime(2026, 1, 13, 12, 0), -1),  # invalid eNPS placeholder
        ],
        "survey_id string, emp_id string, submitted_ts timestamp, enps_score int",
    )
    answers = spark.createDataFrame(
        [
            ("S1", "Q01", 9),  # the eNPS question, not a driver
            ("S1", "Q02", 4),
            ("S1", "Q10", 2),
            ("S9", "Q02", 1),
            ("S2", "Q02", 3),
        ],
        "survey_id string, question_id string, numeric_score int",
    )
    return scd2, timesheets, responses, answers


def _rows(df):
    return {r["emp_id"]: r for r in df.collect()}


def test_population_and_point_in_time_attributes(frames):
    rows = _rows(gcf.build(*frames, SNAP, "2026-04-30"))
    assert set(rows) == {"E1", "E2", "E3", "E5"}  # E4 left before the snapshot
    e1 = rows["E1"]
    assert e1["department"] == "Data"  # not Engineering (changed after the snapshot)
    assert e1["hourly_rate_eur"] == 60.0
    assert e1["snapshot_date"] == date(2026, 1, 17)
    # Data/Senior peers on the snapshot: 60, 40, 50 -> median 50.
    assert e1["compa_ratio"] == pytest.approx(1.2)
    assert rows["E2"]["compa_ratio"] == pytest.approx(0.8)
    assert rows["E5"]["compa_ratio"] == pytest.approx(1.0)
    assert e1["tenure_years"] == pytest.approx(4.0)
    assert e1["months_since_promotion"] == pytest.approx(6.0)
    assert rows["E5"]["months_since_promotion"] == pytest.approx(24.0)  # falls back to hire_date


def test_timesheet_and_survey_features_stop_at_snapshot(frames):
    rows = _rows(gcf.build(*frames, SNAP, "2026-04-30"))
    e1 = rows["E1"]
    assert e1["avg_daily_hours"] == pytest.approx(7.0)  # 14 h over 2 days; Jan 20 ignored
    assert e1["weekend_work_days"] == 1
    assert e1["has_survey_response"] is True
    assert e1["enps_score"] == 9  # wave 1 response, not the later one
    assert e1["q02"] == 4 and e1["q10"] == 2 and e1["q03"] is None

    e2 = rows["E2"]
    assert e2["avg_daily_hours"] is None and e2["weekend_work_days"] == 0
    assert e2["has_survey_response"] is True
    assert e2["enps_score"] is None  # -1 is not a valid score
    assert e2["q02"] == 3

    assert rows["E3"]["has_survey_response"] is False


def test_label_within_90_days(frames):
    rows = _rows(gcf.build(*frames, SNAP, "2026-04-30"))
    assert rows["E2"]["churned_within_quarter"] == 1
    assert rows["E3"]["churned_within_quarter"] == 0  # leaves after the 90-day window
    assert rows["E1"]["churned_within_quarter"] == 0
    assert all(r["label_complete"] for r in rows.values())


def test_label_incomplete_before_horizon(frames):
    rows = _rows(gcf.build(*frames, SNAP, "2026-02-15"))
    # E2's termination (Mar 1) is not known yet on Feb 15.
    assert rows["E2"]["churned_within_quarter"] == 0
    assert not any(r["label_complete"] for r in rows.values())


def test_run_skips_before_snapshot_and_is_idempotent(spark, frames, tmp_path: Path):
    lake = str(tmp_path)
    names = ("silver_employees_scd2", "silver_timesheets", "silver_survey_responses")
    for name, df in zip((*names, "silver_survey_answers"), frames):
        df.write.format("delta").save(f"{lake}/silver/{name}")

    assert gcf.run(spark, "2026-01-16", lake, run_id="early") is None
    assert not Path(f"{lake}/gold/{gcf.TABLE_NAME}").exists()

    gcf.run(spark, "2026-04-30", lake, run_id="r1")
    gcf.run(spark, "2026-04-30", lake, run_id="r2")
    out = spark.read.format("delta").load(f"{lake}/gold/{gcf.TABLE_NAME}")
    assert out.count() == 4
    assert out.select("emp_id").distinct().count() == 4
    assert {r["_run_id"] for r in out.collect()} == {"r2"}
    assert list(out.columns) == [*gcf.OUTPUT_COLUMNS, "_as_of_date", "_run_id", "_gold_updated_at"]
