"""Unit tests for the survey Silver job: `silver_survey_responses` and `silver_survey_answers`."""

from __future__ import annotations

from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from spark_jobs.bronze.ingest_crm_surveys import EMPLOYEE_SURVEYS_RAW_SCHEMA
from spark_jobs.bronze.ingest_reference import SURVEY_QUESTIONS_RAW_SCHEMA
from spark_jobs.common.bronze_io import add_metadata, write_daily
from spark_jobs.silver import transform_surveys

DAY = "2026-01-09"
DIMENSIONS = [
    "enps",
    "work_life_balance",
    "compensation_fairness",
    "manager_support",
    "career_growth",
    "role_clarity",
    "team_collaboration",
    "tools_and_processes",
    "leadership_vision",
    "recognition",
]


def _questions() -> list[tuple]:
    rows = [("Q01", "enps", 0, 10, "Recommend us?")]
    rows += [(f"Q{i:02d}", DIMENSIONS[i - 1], 1, 5, f"Prompt {i}") for i in range(2, 11)]
    return rows


def _answers(enps: int, q02: int = 4, comment: str | None = "ok") -> list[tuple]:
    answers = [("Q01", "enps", enps, comment), ("Q02", "work_life_balance", q02, comment)]
    answers += [(f"Q{i:02d}", DIMENSIONS[i - 1], 3, comment) for i in range(3, 11)]
    return answers


def _seed(spark: SparkSession, lake: Path) -> None:
    questions = add_metadata(spark.createDataFrame(_questions(), SURVEY_QUESTIONS_RAW_SCHEMA), DAY)
    questions.write.format("delta").mode("overwrite").save(
        str(lake / "bronze" / "survey_questions")
    )

    ts = "2026-01-09T08:00:00Z"
    later = "2026-01-09T09:00:00Z"
    rows = [
        ("S-1", "EMP_1", ts, 10, "great", _answers(10)),  # Promoter
        ("S-1", "EMP_1", later, 3, "dupe", _answers(3)),  # later duplicate -> dropped
        ("S-2", "EMP_2", ts, 7, "", _answers(7, comment="  ")),  # Passive, blank comments
        ("S-3", "EMP_3", ts, 2, None, _answers(2, q02=11, comment=None)),  # Q02 out of range
        ("S-4", "EMP_4", ts, -1, "x", _answers(-1)),  # Q01 out of range, no category
        ("S-5", None, ts, 9, "x", _answers(9)),  # missing emp_id -> response quarantined
    ]
    df = add_metadata(spark.createDataFrame(rows, EMPLOYEE_SURVEYS_RAW_SCHEMA), DAY)
    write_daily(df, str(lake / "bronze" / "employee_surveys"), DAY)


def _load(spark: SparkSession, lake: Path, *parts: str):
    return spark.read.format("delta").load(str(lake.joinpath(*parts)))


def test_responses_dedup_and_enps_category(spark: SparkSession, tmp_path: Path) -> None:
    lake = tmp_path / "lake"
    _seed(spark, lake)

    transform_surveys.run(spark, DAY, str(lake), run_id="t1")

    responses = _load(spark, lake, "silver", "silver_survey_responses")
    by_id = {r["survey_id"]: r for r in responses.collect()}
    assert sorted(by_id) == ["S-1", "S-2", "S-3", "S-4"]
    assert by_id["S-1"]["enps_score"] == 10  # earliest submission kept
    assert by_id["S-1"]["_duplicate_count"] == 2
    assert by_id["S-1"]["enps_category"] == "Promoter"
    assert by_id["S-2"]["enps_category"] == "Passive"
    assert by_id["S-2"]["has_overall_comment"] is False
    assert by_id["S-3"]["enps_category"] == "Detractor"
    assert by_id["S-4"]["enps_category"] is None
    assert by_id["S-1"]["submitted_ts"] is not None

    resp_q = _load(spark, lake, "silver_quarantine", "survey_responses").collect()
    assert [(r["survey_id"], r["dq_reasons"]) for r in resp_q] == [("S-5", ["missing_emp_id"])]


def test_answers_explode_quarantine_and_comment_flag(spark: SparkSession, tmp_path: Path) -> None:
    lake = tmp_path / "lake"
    _seed(spark, lake)

    transform_surveys.run(spark, DAY, str(lake), run_id="t2")

    answers = _load(spark, lake, "silver", "silver_survey_answers")
    quarantine = _load(spark, lake, "silver_quarantine", "survey_answers")

    # 4 valid responses x 10 answers = 40; two are out of range.
    assert answers.count() == 38
    assert answers.select("survey_id", "question_id").distinct().count() == 38
    bad = {(r["survey_id"], r["question_id"]): r["dq_reasons"] for r in quarantine.collect()}
    assert bad == {("S-3", "Q02"): ["score_out_of_range"], ("S-4", "Q01"): ["score_out_of_range"]}

    blank = answers.filter(~F.col("has_written_comment"))
    assert {r["survey_id"] for r in blank.collect()} == {"S-2", "S-3"}
    assert answers.filter("survey_id = 'S-1'").first()["has_written_comment"] is True

    audit = _load(spark, lake, "dq", "dq_audit_results")
    status = {
        (r["table_name"], r["check_name"]): r["status"]
        for r in audit.filter("table_name like 'silver_survey%'").collect()
    }
    assert status[("silver_survey_responses", "row_reconciliation")] == "PASS"
    assert status[("silver_survey_responses", "unique_survey_id")] == "PASS"
    assert status[("silver_survey_answers", "row_reconciliation")] == "PASS"
    assert status[("silver_survey_answers", "unique_survey_question")] == "PASS"
    assert status[("silver_survey_answers", "quarantine_score_out_of_range")] == "WARN"


def test_rerun_is_idempotent(spark: SparkSession, tmp_path: Path) -> None:
    lake = tmp_path / "lake"
    _seed(spark, lake)

    transform_surveys.run(spark, DAY, str(lake), run_id="t3")
    transform_surveys.run(spark, DAY, str(lake), run_id="t4")

    assert _load(spark, lake, "silver", "silver_survey_responses").count() == 4
    assert _load(spark, lake, "silver", "silver_survey_answers").count() == 38
    assert _load(spark, lake, "silver_quarantine", "survey_answers").count() == 2


def test_day_without_bronze_rows_is_skipped(spark: SparkSession, tmp_path: Path) -> None:
    lake = tmp_path / "lake"
    _seed(spark, lake)

    assert transform_surveys.run(spark, "2026-01-01", str(lake), run_id="t5") is None
