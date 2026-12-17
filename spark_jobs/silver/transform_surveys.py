"""Silver job: `bronze/employee_surveys` -> `silver_survey_responses` + `silver_survey_answers`.

Processes one `_batch_date` at a time and replaces only that partition (idempotent).
On survey days there is one Bronze file; non-wave days have no Bronze rows and are skipped.

1. Deduplicate submissions by `survey_id`. Tie-breaker (deterministic): keep the earliest
   `submitted_at`, then the latest `_ingested_at`, then the lowest `enps_score`, then the
   alphabetically first `overall_comment`. `_duplicate_count` records how many raw rows
   shared the `survey_id`. Rows with a NULL `survey_id` are all kept, for quarantine.
2. Response-level rows (`silver_survey_responses`) get `submitted_ts` (UTC timestamp),
   `enps_category` (Promoter 9-10, Passive 7-8, Detractor 0-6, NULL if the score is outside
   0-10) and `has_overall_comment`. Rows with a missing `survey_id`/`emp_id` go to
   `silver_quarantine/survey_responses`.
3. `explode()` the `answers` array of the valid responses (10 entries per survey) and
   broadcast-join `bronze/survey_questions` for `scale_min`/`scale_max`. Answers failing a
   rule go to `silver_quarantine/survey_answers` with `dq_reasons: array<string>`:
   `unknown_question_id`, `missing_numeric_score`, `score_out_of_range`
   (outside `[scale_min, scale_max]`, e.g. -1 or 11).
4. `has_written_comment` is `trim(written_answer) <> ''`; NULL or blank means false.
   Blank comments are valid answers (flagged, not quarantined).
5. Audit: ERROR checks (non-null and unique `survey_id`, unique `(survey_id, question_id)`,
   row reconciliation for responses and answers: valid + quarantined must equal the
   deduplicated input, so no row is silently lost) and WARN checks (answer quarantine ratio
   > 8%, duplicate rate > 10%, blank written comments > 10%, count per quarantine reason).

Reference: `docs/STUDENT_ASSIGNMENT.md` (Sections 3.3, 3.5, 4.2.B.7) and `docs/SANITY_CHECKS.md`.
"""

from __future__ import annotations

import argparse
import uuid

from delta.tables import DeltaTable
from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from dq.framework import DQCheckResult, enforce_dq_gate, write_audit_results
from spark_jobs.common.bronze_io import write_daily
from spark_jobs.common.spark_session import get_lakehouse_root, get_spark_session, join_path
from spark_jobs.silver.hr_dq import make_result, ratio_result

RESPONSES_TABLE = "silver_survey_responses"
ANSWERS_TABLE = "silver_survey_answers"
QUARANTINE_RATIO_MAX = 0.08
DUPLICATE_RATIO_MAX = 0.10
BLANK_COMMENT_RATIO_MAX = 0.10
RESPONSE_REASONS = ("missing_survey_id", "missing_emp_id")
ANSWER_REASONS = ("unknown_question_id", "missing_numeric_score", "score_out_of_range")
RESPONSE_COLUMNS = (
    "survey_id",
    "emp_id",
    "submitted_at",
    "submitted_ts",
    "enps_score",
    "enps_category",
    "overall_comment",
    "has_overall_comment",
    "_duplicate_count",
    "_batch_date",
    "_source_file",
    "_ingested_at",
)
ANSWER_COLUMNS = (
    "survey_id",
    "emp_id",
    "submitted_ts",
    "question_id",
    "dimension",
    "numeric_score",
    "scale_min",
    "scale_max",
    "written_answer",
    "has_written_comment",
    "_batch_date",
    "_source_file",
    "_ingested_at",
)


def deduplicate(bronze_day: DataFrame) -> DataFrame:
    """One row per `survey_id` (rows with NULL `survey_id` are all kept, for quarantine)."""
    tie_break = Window.partitionBy("survey_id").orderBy(
        F.col("submitted_at").asc_nulls_last(),
        F.col("_ingested_at").desc(),
        F.col("enps_score").asc_nulls_last(),
        F.col("overall_comment").asc_nulls_last(),
    )
    ranked = bronze_day.withColumn("_rn", F.row_number().over(tie_break)).withColumn(
        "_duplicate_count", F.count(F.lit(1)).over(Window.partitionBy("survey_id"))
    )
    keep = F.col("survey_id").isNull() | (F.col("_rn") == 1)
    return (
        ranked.filter(keep)
        .withColumn(
            "_duplicate_count",
            F.when(F.col("survey_id").isNull(), F.lit(1)).otherwise(F.col("_duplicate_count")),
        )
        .drop("_rn")
    )


def enps_category(score: F.Column) -> F.Column:
    """Promoter 9-10, Passive 7-8, Detractor 0-6; NULL for a missing or out-of-range score."""
    return (
        F.when(score.between(9, 10), F.lit("Promoter"))
        .when(score.between(7, 8), F.lit("Passive"))
        .when(score.between(0, 6), F.lit("Detractor"))
    )


def build_responses(dedup_df: DataFrame) -> DataFrame:
    """Add derived columns and the failed-rule list at response level."""
    reasons = F.array(
        F.when(F.col("survey_id").isNull(), F.lit("missing_survey_id")),
        F.when(F.col("emp_id").isNull(), F.lit("missing_emp_id")),
    )
    return (
        dedup_df.withColumn("submitted_ts", F.to_timestamp("submitted_at"))
        .withColumn("enps_category", enps_category(F.col("enps_score")))
        .withColumn(
            "has_overall_comment",
            F.coalesce(F.trim(F.col("overall_comment")) != "", F.lit(False)),
        )
        .withColumn("dq_reasons", F.filter(reasons, lambda r: r.isNotNull()))
    )


def build_answers(valid_responses: DataFrame, questions_df: DataFrame) -> DataFrame:
    """Explode the answers of valid responses, attach the question scale, list failed rules."""
    questions = questions_df.select(
        F.col("question_id").alias("_q_question_id"),
        F.col("scale_min"),
        F.col("scale_max"),
    )
    exploded = valid_responses.select(
        "survey_id",
        "emp_id",
        "submitted_ts",
        F.explode("answers").alias("_a"),
        "_batch_date",
        "_source_file",
        "_ingested_at",
    ).select(
        "survey_id",
        "emp_id",
        "submitted_ts",
        F.col("_a.question_id").alias("question_id"),
        F.col("_a.dimension").alias("dimension"),
        F.col("_a.numeric_score").alias("numeric_score"),
        F.col("_a.written_answer").alias("written_answer"),
        "_batch_date",
        "_source_file",
        "_ingested_at",
    )
    joined = exploded.join(
        F.broadcast(questions), F.col("question_id") == F.col("_q_question_id"), "left"
    )
    reasons = F.array(
        F.when(F.col("_q_question_id").isNull(), F.lit("unknown_question_id")),
        F.when(F.col("numeric_score").isNull(), F.lit("missing_numeric_score")),
        F.when(
            F.col("numeric_score").isNotNull()
            & F.col("scale_min").isNotNull()
            & (
                (F.col("numeric_score") < F.col("scale_min"))
                | (F.col("numeric_score") > F.col("scale_max"))
            ),
            F.lit("score_out_of_range"),
        ),
    )
    return joined.withColumn(
        "has_written_comment",
        F.coalesce(F.trim(F.col("written_answer")) != "", F.lit(False)),
    ).withColumn("dq_reasons", F.filter(reasons, lambda r: r.isNotNull()))


def _reason_counts(quarantine_df: DataFrame) -> dict[str, int]:
    return {
        r["reason"]: r["n"]
        for r in quarantine_df.select(F.explode("dq_reasons").alias("reason"))
        .groupBy("reason")
        .agg(F.count(F.lit(1)).alias("n"))
        .collect()
    }


def survey_checks(
    *,
    valid_responses: DataFrame,
    quarantine_responses: DataFrame,
    valid_answers: DataFrame,
    quarantine_answers: DataFrame,
    bronze_day: DataFrame,
    expected_answers: int,
    batch_date: str,
    run_id: str,
) -> list[DQCheckResult]:
    resp_common = {"run_id": run_id, "batch_date": batch_date, "table_name": RESPONSES_TABLE}
    ans_common = {"run_id": run_id, "batch_date": batch_date, "table_name": ANSWERS_TABLE}

    bronze_count = bronze_day.count()
    # Rows that must survive dedup, counted independently from the Bronze input.
    expected_kept = (
        bronze_day.select("survey_id").distinct().filter(F.col("survey_id").isNotNull()).count()
        + bronze_day.filter(F.col("survey_id").isNull()).count()
    )
    valid_resp = valid_responses.count()
    quarantine_resp = quarantine_responses.count()
    kept = valid_resp + quarantine_resp
    duplicates_removed = bronze_count - kept

    valid_ans = valid_answers.count()
    quarantine_ans = quarantine_answers.count()
    answers_total = valid_ans + quarantine_ans
    blank_comments = valid_answers.filter(~F.col("has_written_comment")).count()
    reason_counts = _reason_counts(quarantine_answers)
    response_reason_counts = _reason_counts(quarantine_responses)

    results = [
        make_result(
            **resp_common,
            check_name="not_null_survey_id",
            severity="ERROR",
            failed_count=valid_responses.filter(F.col("survey_id").isNull()).count(),
            total_count=valid_resp,
        ),
        make_result(
            **resp_common,
            check_name="unique_survey_id",
            severity="ERROR",
            failed_count=valid_resp - valid_responses.select("survey_id").distinct().count(),
            total_count=valid_resp,
        ),
        make_result(
            **resp_common,
            check_name="row_reconciliation",
            severity="ERROR",
            failed_count=abs(kept - expected_kept),
            total_count=bronze_count,
        ),
        ratio_result(
            **resp_common,
            check_name="duplicate_rate",
            failed_count=duplicates_removed,
            total_count=bronze_count,
            max_ratio=DUPLICATE_RATIO_MAX,
        ),
        make_result(
            **ans_common,
            check_name="unique_survey_question",
            severity="ERROR",
            failed_count=valid_ans
            - valid_answers.select("survey_id", "question_id").distinct().count(),
            total_count=valid_ans,
        ),
        make_result(
            **ans_common,
            check_name="row_reconciliation",
            severity="ERROR",
            failed_count=abs(answers_total - expected_answers),
            total_count=expected_answers,
        ),
        ratio_result(
            **ans_common,
            check_name="quarantine_ratio",
            failed_count=quarantine_ans,
            total_count=answers_total,
            max_ratio=QUARANTINE_RATIO_MAX,
        ),
        ratio_result(
            **ans_common,
            check_name="missing_written_comment_rate",
            failed_count=blank_comments,
            total_count=valid_ans,
            max_ratio=BLANK_COMMENT_RATIO_MAX,
        ),
    ]
    results += [
        make_result(
            **resp_common,
            check_name=f"quarantine_{reason}",
            severity="WARN",
            failed_count=response_reason_counts.get(reason, 0),
            total_count=kept,
        )
        for reason in RESPONSE_REASONS
    ]
    results += [
        make_result(
            **ans_common,
            check_name=f"quarantine_{reason}",
            severity="WARN",
            failed_count=reason_counts.get(reason, 0),
            total_count=answers_total,
        )
        for reason in ANSWER_REASONS
    ]
    return results


def run(
    spark: SparkSession,
    batch_date: str,
    lakehouse_root: str | None = None,
    run_id: str | None = None,
) -> tuple[DataFrame, DataFrame, DataFrame] | None:
    """Build the survey Silver tables for `batch_date`.

    Returns `(responses, answers, answer_quarantine)` or None if there are no Bronze rows.
    """
    lakehouse = get_lakehouse_root(lakehouse_root)
    resolved_run_id = run_id or f"manual-{batch_date}-{uuid.uuid4().hex[:8]}"
    bronze_path = join_path(lakehouse, "bronze", "employee_surveys")
    questions_path = join_path(lakehouse, "bronze", "survey_questions")
    responses_path = join_path(lakehouse, "silver", RESPONSES_TABLE)
    answers_path = join_path(lakehouse, "silver", ANSWERS_TABLE)
    resp_quarantine_path = join_path(lakehouse, "silver_quarantine", "survey_responses")
    ans_quarantine_path = join_path(lakehouse, "silver_quarantine", "survey_answers")
    audit_path = join_path(lakehouse, "dq", "dq_audit_results")

    if not DeltaTable.isDeltaTable(spark, bronze_path):
        print(f"[{RESPONSES_TABLE}] Bronze table missing at {bronze_path}; skipping {batch_date}")
        return None

    bronze_day = (
        spark.read.format("delta")
        .load(bronze_path)
        .filter(F.col("_batch_date") == F.to_date(F.lit(batch_date)))
    )
    if bronze_day.count() == 0:
        print(f"[{RESPONSES_TABLE}] no Bronze rows for {batch_date}, skipping")
        return None

    questions_df = spark.read.format("delta").load(questions_path)
    responses = build_responses(deduplicate(bronze_day)).cache()
    run_cols = (
        F.lit(resolved_run_id).alias("_run_id"),
        F.current_timestamp().alias("_silver_updated_at"),
    )

    valid_in = responses.filter(F.size("dq_reasons") == 0)
    # Answers of the valid, deduplicated responses; this is what the Silver job must account for.
    expected_answers = valid_in.select(F.explode("answers")).count()
    answers = build_answers(valid_in, questions_df).cache()

    valid_responses = valid_in.select(*RESPONSE_COLUMNS, *run_cols)
    quarantine_responses = responses.filter(F.size("dq_reasons") > 0).select(
        *RESPONSE_COLUMNS, "answers", "dq_reasons", *run_cols
    )
    valid_answers = answers.filter(F.size("dq_reasons") == 0).select(*ANSWER_COLUMNS, *run_cols)
    quarantine_answers = answers.filter(F.size("dq_reasons") > 0).select(
        *ANSWER_COLUMNS, "dq_reasons", *run_cols
    )

    write_daily(valid_responses, responses_path, batch_date)
    write_daily(quarantine_responses, resp_quarantine_path, batch_date)
    write_daily(valid_answers, answers_path, batch_date)
    write_daily(quarantine_answers, ans_quarantine_path, batch_date)

    results = survey_checks(
        valid_responses=valid_responses,
        quarantine_responses=quarantine_responses,
        valid_answers=valid_answers,
        quarantine_answers=quarantine_answers,
        bronze_day=bronze_day,
        expected_answers=expected_answers,
        batch_date=batch_date,
        run_id=resolved_run_id,
    )
    write_audit_results(spark, results, audit_path)
    answers.unpersist()
    responses.unpersist()
    enforce_dq_gate(results)
    return valid_responses, valid_answers, quarantine_answers


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Build silver_survey_responses and silver_survey_answers."
    )
    parser.add_argument("--batch-date", required=True, help="Logical batch date (YYYY-MM-DD).")
    parser.add_argument("--lakehouse-root", default=None, help="Override Lakehouse root path.")
    parser.add_argument("--run-id", default=None, help="Orchestrator run identifier.")
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    spark = get_spark_session("silver-transform-surveys")
    try:
        out = run(spark, args.batch_date, args.lakehouse_root, args.run_id)
        if out is not None:
            responses, answers, quarantine = out
            print(
                f"Silver surveys batch_date={args.batch_date}: responses={responses.count()}, "
                f"answers={answers.count()}, answers_quarantined={quarantine.count()}"
            )
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
