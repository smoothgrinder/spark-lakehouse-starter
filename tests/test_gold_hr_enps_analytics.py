"""Unit tests for `gold_hr_enps_analytics` and `gold_survey_comments`."""

from __future__ import annotations

from datetime import date, datetime
from pathlib import Path

import pytest
from pyspark.sql import SparkSession

from spark_jobs.gold import build_hr_enps_analytics as hr

START = date(2026, 1, 1)
OPEN_END = date(9999, 12, 31)
SCD2_SCHEMA = (
    "emp_id string, department string, seniority_level string, work_mode string, "
    "is_active boolean, termination_date date, churn_type string, valid_from date, valid_to date"
)


def _ts(month: int, day: int) -> datetime:
    return datetime(2026, month, day, 12, 0)


@pytest.fixture()
def frames(spark: SparkSession):
    moved, left_e3, left_e4 = date(2026, 1, 20), date(2026, 1, 15), date(2026, 3, 1)
    scd2 = spark.createDataFrame(
        [
            # E1 moves from Data to Sales between the two waves.
            ("E1", "Data", "Mid", "Remote", True, None, None, START, moved),
            ("E1", "Sales", "Mid", "Remote", True, None, None, moved, OPEN_END),
            ("E2", "Data", "Mid", "Remote", True, None, None, START, OPEN_END),
            # E3 leaves during wave 1, E4 after wave 2 has started.
            ("E3", "Data", "Mid", "Remote", True, None, None, START, left_e3),
            ("E3", "Data", "Mid", "Remote", False, left_e3, "voluntary", left_e3, OPEN_END),
            ("E4", "Data", "Mid", "Remote", True, None, None, START, left_e4),
            ("E4", "Data", "Mid", "Remote", False, left_e4, "involuntary", left_e4, OPEN_END),
            # E5 never answers: the group exists only through its headcount.
            ("E5", "Finance", "Lead", "Onsite", True, None, None, START, OPEN_END),
        ],
        SCD2_SCHEMA,
    )
    responses = spark.createDataFrame(
        [
            ("S1", "E1", _ts(1, 9), 10, "Promoter"),
            ("S2", "E2", _ts(1, 16), 3, "Detractor"),  # 7 days after S1: still wave 1
            ("S3", "E3", _ts(1, 10), 7, "Passive"),
            ("S4", "E4", _ts(1, 10), -1, None),  # invalid score: not a respondent
            ("S5", "E1", _ts(2, 20), 9, "Promoter"),  # wave 2, now in Sales
            ("S6", "E9", _ts(2, 21), 5, "Detractor"),  # no SCD2 version
        ],
        hr.RESPONSES_SCHEMA,
    )
    answers = spark.createDataFrame(
        [
            ("S1", "Q01", "enps", 10, "great", True),
            ("S1", "Q02", "work_life_balance", 5, "balanced", True),
            ("S2", "Q02", "work_life_balance", 2, " ", False),
            ("S3", "Q02", "work_life_balance", 4, None, False),
            ("S4", "Q02", "work_life_balance", 1, "tired", True),
            ("S5", "Q10", "recognition", 3, "fine", True),
        ],
        hr.ANSWERS_SCHEMA,
    )
    return responses, answers, scd2


def _rows(df):
    return {tuple(r[c] for c in hr.GRAIN): r for r in df.collect()}


DATA_W1 = ("Data", "Mid", "Remote", 1)


def test_waves_are_derived_from_gaps(spark, frames):
    from pyspark.sql import functions as F

    waves = hr.survey_waves(frames[0], F.to_date(F.lit("2026-03-31")))
    got = {
        (r["survey_wave"], r["wave_start"], r["next_wave_start"])
        for r in waves.select("survey_wave", "wave_start", "next_wave_start").distinct().collect()
    }
    assert got == {
        (1, date(2026, 1, 9), date(2026, 2, 20)),
        (2, date(2026, 2, 20), date(2026, 4, 1)),  # last wave runs to batch_date inclusive
    }


def test_enps_drivers_and_point_in_time_attributes(frames):
    rows = _rows(hr.build(*frames, "2026-03-31"))
    wave1 = rows[DATA_W1]
    assert wave1["respondent_count"] == 3  # S4 (-1) is excluded
    assert (wave1["promoter_count"], wave1["passive_count"], wave1["detractor_count"]) == (1, 1, 1)
    assert wave1["enps_score"] == 0.0
    assert wave1["avg_q02"] == pytest.approx(3.67)  # (5 + 2 + 4) / 3, without S4
    assert wave1["avg_q10"] is None
    # E1 answered wave 2 from Sales and stays in Data for wave 1.
    sales = rows[("Sales", "Mid", "Remote", 2)]
    assert (sales["respondent_count"], sales["enps_score"], sales["avg_q10"]) == (1, 100.0, 3.0)
    assert rows[("Unknown", "Unknown", "Unknown", 2)]["respondent_count"] == 1
    assert sum(r["respondent_count"] for r in rows.values()) == 5


def test_attrition_per_wave_window(frames):
    rows = _rows(hr.build(*frames, "2026-03-31"))
    wave1 = rows[DATA_W1]
    assert wave1["headcount"] == 4
    assert (wave1["voluntary_leavers"], wave1["involuntary_leavers"]) == (1, 0)
    assert wave1["voluntary_attrition_rate"] == 25.0
    wave2 = rows[("Data", "Mid", "Remote", 2)]  # E2 and E4 left in Data
    assert wave2["headcount"] == 2
    assert (wave2["voluntary_leavers"], wave2["involuntary_leavers"]) == (0, 1)
    assert wave2["involuntary_attrition_rate"] == 50.0
    # Group without respondents: kept, with NULL eNPS instead of 0.
    finance = rows[("Finance", "Lead", "Onsite", 1)]
    assert (finance["respondent_count"], finance["headcount"]) == (0, 1)
    assert finance["enps_score"] is None
    # No headcount: rates are NULL, not a division by zero.
    assert rows[("Unknown", "Unknown", "Unknown", 2)]["voluntary_attrition_rate"] is None


def test_as_of_date_hides_the_future(frames):
    rows = _rows(hr.build(*frames, "2026-01-12"))
    assert {k[3] for k in rows} == {1}
    assert rows[DATA_W1]["respondent_count"] == 2  # S2 is submitted on 01-16
    assert rows[DATA_W1]["voluntary_leavers"] == 0  # E3 leaves on 01-15


def test_comments_are_non_blank_and_anonymous(frames):
    comments = hr.build_comments(*frames, "2026-03-31")
    assert "emp_id" not in comments.columns
    rows = {(r["survey_id"], r["question_id"]): r for r in comments.collect()}
    assert set(rows) == {("S1", "Q01"), ("S1", "Q02"), ("S4", "Q02"), ("S5", "Q10")}
    assert rows[("S5", "Q10")]["department"] == "Sales"
    assert rows[("S5", "Q10")]["survey_wave"] == 2


def test_run_is_idempotent(spark, frames, tmp_path: Path):
    lake = str(tmp_path)
    names = ("silver_survey_responses", "silver_survey_answers", "silver_employees_scd2")
    for name, df in zip(names, frames, strict=True):
        df.write.format("delta").save(f"{lake}/silver/{name}")

    first = hr.run(spark, "2026-03-31", lake, run_id="r1").select(*hr.OUTPUT_COLUMNS).collect()
    second = hr.run(spark, "2026-03-31", lake, run_id="r2")
    assert {r["_run_id"] for r in second.collect()} == {"r2"}
    assert set(second.select(*hr.OUTPUT_COLUMNS).collect()) == set(first)
    assert second.select(*hr.GRAIN).distinct().count() == len(first)
    comments = spark.read.format("delta").load(f"{lake}/gold/{hr.COMMENTS_TABLE}")
    assert comments.count() == 4


def test_before_first_wave_writes_empty_tables(spark, frames, tmp_path: Path):
    lake = str(tmp_path)
    frames[2].write.format("delta").save(f"{lake}/silver/silver_employees_scd2")

    out = hr.run(spark, "2026-01-05", lake, run_id="r1")
    assert out.count() == 0
    assert out.columns == [*hr.OUTPUT_COLUMNS, "_as_of_date", "_run_id", "_gold_updated_at"]
