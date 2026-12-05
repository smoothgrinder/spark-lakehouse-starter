"""Tests for `silver_survey_responses` / `silver_survey_answers`."""

from __future__ import annotations

import json
from pathlib import Path

from spark_jobs.common.spark_session import join_path
from spark_jobs.silver.transform_surveys import transform_surveys

WAVE_DAY = "2026-01-09"
EMPTY_DAY = "2026-01-12"
BRONZE_SCHEMA = (
    "survey_id string, emp_id string, submitted_at string, enps_score string,"
    " overall_comment string, answers string, _source_file string, _batch_date string,"
    " _ingested_at string"
)
QUESTIONS = [
    ("Q01", "enps", "0", "10", "recommend?"),
    ("Q02", "work_life_balance", "1", "5", "balance?"),
    ("Q03", "compensation_fairness", "1", "5", "pay?"),
]


def _answers(q01=9, q02=4, q03=3, w02="ok", w03="fine") -> str:
    return json.dumps(
        [
            {
                "question_id": "Q01",
                "dimension": "enps",
                "numeric_score": q01,
                "written_answer": "x",
            },
            {
                "question_id": "Q02",
                "dimension": "work_life_balance",
                "numeric_score": q02,
                "written_answer": w02,
            },
            {
                "question_id": "Q03",
                "dimension": "compensation_fairness",
                "numeric_score": q03,
                "written_answer": w03,
            },
        ]
    )


def _survey(
    survey_id, emp, enps, answers, submitted="2026-01-09T08:00:00Z", ingested="2026-01-09 10:00:00"
):
    return (survey_id, emp, submitted, str(enps), "comment", answers, "f.jsonl", WAVE_DAY, ingested)


def _setup(spark, root: Path, rows: list[tuple]) -> str:
    lakehouse = str(root / "lakehouse")
    spark.createDataFrame(rows, BRONZE_SCHEMA).selectExpr(
        "survey_id",
        "emp_id",
        "submitted_at",
        "enps_score",
        "overall_comment",
        "answers",
        "_source_file",
        "to_date(_batch_date) as _batch_date",
        "to_timestamp(_ingested_at) as _ingested_at",
    ).write.format("delta").mode("overwrite").save(
        join_path(lakehouse, "bronze", "employee_surveys")
    )
    spark.createDataFrame(
        QUESTIONS,
        "question_id string, dimension string, scale_min string, scale_max string,"
        " prompt_text string",
    ).write.format("delta").mode("overwrite").save(
        join_path(lakehouse, "bronze", "survey_questions")
    )
    return lakehouse


ROWS = [
    _survey("S1", "EMP_1", 9, _answers()),  # promoter
    _survey("S2", "EMP_2", 7, _answers(q02=0)),  # passive, Q02 out of range
    _survey("S3", "EMP_3", 3, _answers(w02="   ", w03=None)),  # detractor, blank comments
    _survey("S4", "EMP_4", 11, _answers(q01=11)),  # enps out of range -> response quarantine
    _survey(
        "S1",
        "EMP_1",
        9,
        _answers(q03=5),
        ingested="2026-01-09 09:00:00",
        submitted="2026-01-09T07:00:00Z",
    ),  # older duplicate of S1
]


def test_dedup_enps_category_bounds_and_blank_comments(spark, tmp_path: Path) -> None:
    lakehouse = _setup(spark, tmp_path, ROWS)
    counts = transform_surveys(spark, WAVE_DAY, lakehouse, "t")

    assert counts["source"] == 5
    assert counts["responses_deduplicated"] == 1
    assert counts["responses_valid"] == 3 and counts["responses_quarantined"] == 1

    read = lambda *p: spark.read.format("delta").load(join_path(lakehouse, *p))  # noqa: E731
    responses = {r["survey_id"]: r for r in read("silver", "silver_survey_responses").collect()}
    assert set(responses) == {"S1", "S2", "S3"}
    assert [responses[s]["enps_category"] for s in ("S1", "S2", "S3")] == [
        "Promoter",
        "Passive",
        "Detractor",
    ]
    assert responses["S1"]["survey_wave"] == 1

    q_resp = read("silver_quarantine", "survey_responses").collect()
    assert [(r["survey_id"], list(r["dq_reasons"])) for r in q_resp] == [
        ("S4", ["enps_out_of_range"])
    ]

    # 4 deduplicated surveys x 3 answers = 12 answers: 1 Q01=11 (S4) + 1 Q02=0 (S2) rejected
    q_ans = read("silver_quarantine", "survey_answers").collect()
    assert sorted((r["survey_id"], r["question_id"]) for r in q_ans) == [
        ("S2", "Q02"),
        ("S4", "Q01"),
    ]
    assert all(list(r["dq_reasons"]) == ["score_out_of_range"] for r in q_ans)

    answers = read("silver", "silver_survey_answers")
    assert answers.count() == 10
    blank = answers.filter("survey_id = 'S3' AND question_id IN ('Q02', 'Q03')").collect()
    assert all(r["written_answer"] is None and r["has_written_comment"] is False for r in blank)
    assert answers.filter("survey_id = 'S1' AND question_id = 'Q02'").first()["scale_max"] == 5


def test_rerun_is_idempotent(spark, tmp_path: Path) -> None:
    lakehouse = _setup(spark, tmp_path, ROWS)
    assert transform_surveys(spark, WAVE_DAY, lakehouse, "a") == transform_surveys(
        spark, WAVE_DAY, lakehouse, "b"
    )
    answers = spark.read.format("delta").load(
        join_path(lakehouse, "silver", "silver_survey_answers")
    )
    assert answers.count() == 10
    audit = spark.read.format("delta").load(join_path(lakehouse, "dq", "dq_audit_results"))
    assert audit.filter("status = 'FAIL'").count() == 0
    # the missing-comment check is a soft WARN, not a failure
    assert audit.filter("check_name = 'missing_written_comment' AND status = 'WARN'").count() >= 1


def test_batch_without_surveys_succeeds_and_writes_nothing(spark, tmp_path: Path) -> None:
    lakehouse = _setup(spark, tmp_path, ROWS)
    counts = transform_surveys(spark, EMPTY_DAY, lakehouse, "empty")  # no bronze rows that day
    assert counts["source"] == 0
    assert counts["responses_valid"] == counts["answers_valid"] == 0
