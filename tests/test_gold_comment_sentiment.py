"""Tests for the NLP bonus mart `gold_survey_comment_sentiment`."""

from __future__ import annotations

from datetime import date
from pathlib import Path

from pyspark.sql import Row, SparkSession

from spark_jobs.common.spark_session import join_path
from spark_jobs.gold.build_survey_comment_sentiment import (
    OUTPUT_COLUMNS,
    attach_employee_attributes,
    collect_comments,
    run,
    score_comments,
)

W1 = date(2026, 1, 10)


def _answer(survey_id: str, emp_id: str, question_id: str, dimension: str, text: str) -> Row:
    return Row(
        survey_id=survey_id,
        emp_id=emp_id,
        question_id=question_id,
        dimension=dimension,
        survey_wave=1,
        submitted_date=W1,
        written_answer=text,
    )


def _answers(spark: SparkSession):
    return spark.createDataFrame(
        [
            _answer("S1", "E1", "Q02", "work_life_balance", "Too much overtime, I am exhausted"),
            _answer("S1", "E1", "Q04", "manager_support", "My manager is great and supportive"),
            _answer("S1", "E1", "Q05", "career_growth", "   "),
            _answer("S2", "E2", "Q03", "compensation_fairness", "The salary is not good"),
            _answer("S2", "E2", "Q08", "tools_and_processes", "Meetings on Tuesday"),
            # S3 is a quarantined response (not in silver_survey_responses) -> excluded
            _answer("S3", "E3", "Q02", "work_life_balance", "I love it"),
        ]
    )


def _response(survey_id: str, emp_id: str, comment: str | None) -> Row:
    return Row(
        survey_id=survey_id,
        emp_id=emp_id,
        survey_wave=1,
        submitted_date=W1,
        overall_comment=comment,
    )


def _responses(spark: SparkSession):
    return spark.createDataFrame(
        [
            _response("S1", "E1", "Good team but no clear vision"),
            _response("S2", "E2", None),
        ],
        "survey_id string, emp_id string, survey_wave int, submitted_date date, "
        "overall_comment string",
    )


def _employees(spark: SparkSession):
    return spark.createDataFrame(
        [
            Row(emp_id="E1", valid_from=date(2025, 1, 1), valid_to=date(2026, 1, 5),
                department="Sales", seniority_level="Junior", work_mode="Onsite", is_current=False),
            Row(emp_id="E1", valid_from=date(2026, 1, 6), valid_to=date(9999, 12, 31),
                department="Data", seniority_level="Mid", work_mode="Remote", is_current=True),
        ]
    )  # fmt: skip


def _scored(spark: SparkSession):
    comments = collect_comments(_answers(spark), _responses(spark))
    return {
        (r["survey_id"], r["question_id"]): r for r in score_comments(spark, comments).collect()
    }


def test_collect_comments_uses_valid_responses_only(spark):
    rows = collect_comments(_answers(spark), _responses(spark)).collect()
    keys = sorted((r["survey_id"], r["comment_source"], r["question_id"] or "-") for r in rows)
    assert keys == [
        ("S1", "answer", "Q02"),
        ("S1", "answer", "Q04"),
        ("S1", "overall", "-"),
        ("S2", "answer", "Q03"),
        ("S2", "answer", "Q08"),
    ]  # blank answer, NULL overall comment and quarantined S3 are not comments


def test_sentiment_labels_negation_and_terms(spark):
    s = _scored(spark)
    overtime = s[("S1", "Q02")]
    assert overtime["sentiment_label"] == "negative"
    assert set(overtime["negative_terms"]) >= {"overtime", "exhausted"}
    manager = s[("S1", "Q04")]
    assert manager["sentiment_label"] == "positive"
    assert manager["positive_terms"] == ["great", "supportive"]
    salary = s[("S2", "Q03")]  # "not good" is negated
    assert salary["sentiment_label"] == "negative"
    assert salary["negative_terms"] == ["good"]
    neutral = s[("S2", "Q08")]
    assert (neutral["sentiment_label"], neutral["sentiment_score"]) == ("neutral", 0.0)
    assert all(-1.0 < r["sentiment_score"] < 1.0 for r in s.values())


def test_topics_from_keywords_with_dimension_fallback(spark):
    s = _scored(spark)
    assert s[("S1", "Q02")]["topic"] == "work_life_balance"
    assert s[("S1", "Q04")]["topic"] == "manager_support"
    assert s[("S2", "Q03")]["topic"] == "compensation"
    assert s[("S2", "Q08")]["topic"] == "tools_and_processes"  # no keyword -> question dimension
    # overall comment: tie between team_collaboration and leadership_vision, broken alphabetically
    assert s[("S1", None)]["topic"] == "leadership_vision"


def test_point_in_time_employee_attributes(spark):
    comments = collect_comments(_answers(spark), _responses(spark))
    mart = attach_employee_attributes(score_comments(spark, comments), _employees(spark))
    assert tuple(mart.columns) == OUTPUT_COLUMNS
    by_emp = {r["emp_id"]: r for r in mart.collect()}
    assert (by_emp["E1"]["department"], by_emp["E1"]["work_mode"]) == ("Data", "Remote")
    assert by_emp["E2"]["department"] is None  # no SCD2 version -> kept, flagged by a WARN


def test_run_writes_mart_and_gold_audit_idempotently(spark, tmp_path: Path):
    root = str(tmp_path / "lakehouse")
    for name, df in (
        ("silver_survey_answers", _answers(spark)),
        ("silver_survey_responses", _responses(spark)),
        ("silver_employees_scd2", _employees(spark)),
    ):
        df.write.format("delta").mode("overwrite").save(join_path(root, "silver", name))

    first = run(spark, "2026-01-14", lakehouse_root=root, run_id="r1")
    second = run(spark, "2026-01-14", lakehouse_root=root, run_id="r2")
    assert first == second == {"comments": 5, "positive": 2, "neutral": 1, "negative": 2}

    mart = spark.read.format("delta").load(join_path(root, "gold", "gold_survey_comment_sentiment"))
    assert mart.count() == 5
    audit = spark.read.format("delta").load(join_path(root, "dq", "dq_audit_results"))
    gold = audit.filter("layer = 'gold' AND table_name = 'gold_survey_comment_sentiment'")
    assert gold.filter("run_id <> 'r2'").count() == 0  # re-run replaced the audit rows
    statuses = {r["check_name"]: r["status"] for r in gold.collect()}
    assert statuses["reconciliation_no_silent_loss"] == "PASS"
    assert statuses["comment_without_department"] == "WARN"  # E2 has no SCD2 version
    assert "FAIL" not in statuses.values()


def test_run_on_lakehouse_without_survey_tables_builds_empty_mart(spark, tmp_path: Path) -> None:
    """Days before the first pulse wave (fresh lakehouse): empty mart + PASS audit, no failure."""
    lakehouse = str(tmp_path / "lakehouse")
    counts = run(spark, "2026-01-02", lakehouse_root=lakehouse, run_id="r0")
    assert counts == {"comments": 0, "positive": 0, "neutral": 0, "negative": 0}

    mart = spark.read.format("delta").load(
        join_path(lakehouse, "gold", "gold_survey_comment_sentiment")
    )
    assert mart.count() == 0 and set(OUTPUT_COLUMNS) <= set(mart.columns)
    audit = spark.read.format("delta").load(join_path(lakehouse, "dq", "dq_audit_results"))
    statuses = {r["status"] for r in audit.filter("layer = 'gold'").collect()}
    assert statuses == {"PASS"}
