"""Silver surveys: deduplicated responses and exploded, bounds-checked answers.

`bronze/employee_surveys` (+ `bronze/survey_questions`) ->
- `silver/silver_survey_responses`   (+ `silver_quarantine/survey_responses`)
- `silver/silver_survey_answers`     (+ `silver_quarantine/survey_answers`)

Design decisions (documented for `docs/architecture.md`):
- **Dedup rule:** one row per `survey_id`; the latest `submitted_at` wins, then the newest
  ingestion, then the lexicographically first source file (deterministic). Measured on
  days 1-14: duplicates never cross `_batch_date`, so deduplicating inside the batch is
  enough (787 raw -> 746 distinct).
- **Responses** with an `enps_score` outside 0-10 (or unparseable) go to
  `silver_quarantine/survey_responses` with reason `enps_out_of_range`.
- **Answers** are exploded from ALL deduplicated submissions and judged one by one against
  the `[scale_min, scale_max]` of their question, so a bad answer never silently disappears
  and a good answer is never lost because a sibling answer was bad. (This is also why the
  4 out-of-range `Q01` answers appear in the answer quarantine: 38 on days 1-14.)
- **Blank comments** are normalised to NULL and flagged `has_written_comment = false`
  (kept in Silver, soft WARN check).
- **Waves:** `survey_wave` = 1 for 2026-01-09..16, 2 for 2026-02-20..27.
- An empty batch (any non-wave day, the whole holdout) succeeds and writes nothing.

Idempotent: every table replaces its `_batch_date` partition instead of appending.
"""

from __future__ import annotations

import argparse
from datetime import date

from pyspark.sql import Column, DataFrame, SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import ArrayType, IntegerType, StringType, StructField, StructType

from dq.checks import (
    check_accepted_values,
    check_quarantine_ratio,
    check_reconciliation,
    check_row_condition,
    check_unique_key,
    check_value_range,
)
from dq.framework import check_not_null, enforce_dq_gate, write_audit_results
from spark_jobs.bronze.common import write_daily_partition
from spark_jobs.common.spark_session import get_lakehouse_root, get_spark_session, join_path
from spark_jobs.silver.common import default_run_id, write_quarantine

SURVEY_WAVES: tuple[tuple[int, date, date], ...] = (
    (1, date(2026, 1, 9), date(2026, 1, 16)),
    (2, date(2026, 2, 20), date(2026, 2, 27)),
)
ENPS_MIN, ENPS_MAX = 0, 10
ENPS_CATEGORIES = ("Promoter", "Passive", "Detractor")

ANSWERS_SCHEMA = ArrayType(
    StructType(
        [
            StructField("question_id", StringType()),
            StructField("dimension", StringType()),
            StructField("numeric_score", IntegerType()),
            StructField("written_answer", StringType()),
        ]
    )
)


def _blank_to_null(column: str) -> Column:
    trimmed = F.trim(F.col(column))
    return F.when(F.length(trimmed) == 0, F.lit(None).cast("string")).otherwise(trimmed)


def _wave_expr(date_col: str) -> Column:
    expr = F.lit(None).cast("int")
    for wave, start, end in reversed(SURVEY_WAVES):
        in_wave = F.col(date_col).between(F.lit(start.isoformat()), F.lit(end.isoformat()))
        expr = F.when(in_wave, F.lit(wave)).otherwise(expr)
    return expr


def parse_responses(bronze_df: DataFrame) -> DataFrame:
    """Typed submissions with the raw `answers` JSON parsed into an array of structs."""
    return (
        bronze_df.withColumn("survey_id", _blank_to_null("survey_id"))
        .withColumn("emp_id", _blank_to_null("emp_id"))
        .withColumn("submitted_ts", F.to_timestamp("submitted_at", "yyyy-MM-dd'T'HH:mm:ssX"))
        .withColumn("submitted_date", F.to_date("submitted_ts"))
        .withColumn("survey_wave", _wave_expr("submitted_date"))
        .withColumn("enps_score", F.trim("enps_score").cast("int"))
        .withColumn("overall_comment", _blank_to_null("overall_comment"))
        .withColumn("answers_parsed", F.from_json("answers", ANSWERS_SCHEMA))
        .select(
            "survey_id",
            "emp_id",
            F.col("submitted_ts").alias("submitted_at"),
            "submitted_date",
            "survey_wave",
            "enps_score",
            "overall_comment",
            "answers_parsed",
            "_source_file",
            "_ingested_at",
        )
    )


def deduplicate_responses(responses: DataFrame) -> DataFrame:
    """One row per `survey_id` (latest submission, newest ingestion, first source file)."""
    window = Window.partitionBy("survey_id").orderBy(
        F.col("submitted_at").desc(),
        F.col("_ingested_at").desc(),
        F.col("_source_file").asc(),
    )
    keyed = responses.filter(F.col("survey_id").isNotNull())
    unkeyed = responses.filter(F.col("survey_id").isNull())  # rejected below, never dropped
    deduped = (
        keyed.withColumn("_rn", F.row_number().over(window)).filter(F.col("_rn") == 1).drop("_rn")
    )
    return deduped.unionByName(unkeyed)


def split_responses(deduped: DataFrame, batch_date: str) -> tuple[DataFrame, DataFrame]:
    """Validate submissions; returns (valid responses, quarantined responses)."""
    reasons = F.array(
        F.when(F.col("survey_id").isNull(), F.lit("missing_survey_id")),
        F.when(F.col("emp_id").isNull(), F.lit("missing_emp_id")),
        F.when(F.col("submitted_at").isNull(), F.lit("unparseable_submitted_at")),
        F.when(
            F.col("submitted_at").isNotNull() & F.col("survey_wave").isNull(),
            F.lit("unknown_survey_wave"),
        ),
        F.when(
            F.col("enps_score").isNull()
            | (F.col("enps_score") < ENPS_MIN)
            | (F.col("enps_score") > ENPS_MAX),
            F.lit("enps_out_of_range"),
        ),
    )
    evaluated = deduped.withColumn(
        "dq_reasons", F.filter(reasons, lambda reason: reason.isNotNull())
    ).withColumn("_batch_date", F.to_date(F.lit(batch_date)))

    quarantine = evaluated.filter(F.size("dq_reasons") > 0).select(
        "survey_id",
        "emp_id",
        "submitted_at",
        "enps_score",
        "overall_comment",
        "dq_reasons",
        "_batch_date",
        "_source_file",
    )
    score = F.col("enps_score")
    valid = (
        evaluated.filter(F.size("dq_reasons") == 0)
        .withColumn(
            "enps_category",
            F.when(score >= 9, "Promoter").when(score >= 7, "Passive").otherwise("Detractor"),
        )
        .withColumn("has_overall_comment", F.col("overall_comment").isNotNull())
        .select(
            "survey_id",
            "emp_id",
            "submitted_at",
            "submitted_date",
            "survey_wave",
            "enps_score",
            "enps_category",
            "overall_comment",
            "has_overall_comment",
            "_batch_date",
            "_source_file",
        )
        .withColumn("_silver_updated_at", F.current_timestamp())
    )
    return valid, quarantine


def explode_answers(deduped: DataFrame, questions: DataFrame, batch_date: str) -> DataFrame:
    """One row per answer, joined with its question's scale; reasons added per answer."""
    exploded = deduped.select(
        "survey_id",
        "emp_id",
        "survey_wave",
        "submitted_date",
        "_source_file",
        F.explode_outer("answers_parsed").alias("a"),
    ).select(
        "survey_id",
        "emp_id",
        "survey_wave",
        "submitted_date",
        "_source_file",
        _blank_to_null_expr("a.question_id").alias("question_id"),
        F.col("a.dimension").alias("answer_dimension"),
        F.col("a.numeric_score").alias("numeric_score"),
        _blank_to_null_expr("a.written_answer").alias("written_answer"),
    )
    scale = questions.select(
        "question_id",
        F.col("dimension").alias("question_dimension"),
        F.col("scale_min").cast("int").alias("scale_min"),
        F.col("scale_max").cast("int").alias("scale_max"),
    )
    joined = exploded.join(F.broadcast(scale), on="question_id", how="left")

    reasons = F.array(
        F.when(F.col("question_id").isNull(), F.lit("missing_question_id")),
        F.when(
            F.col("question_id").isNotNull() & F.col("scale_min").isNull(),
            F.lit("unknown_question_id"),
        ),
        F.when(
            F.col("scale_min").isNotNull() & F.col("numeric_score").isNull(),
            F.lit("missing_numeric_score"),
        ),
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
    return (
        joined.withColumn("dimension", F.coalesce("answer_dimension", "question_dimension"))
        .withColumn("has_written_comment", F.col("written_answer").isNotNull())
        .withColumn("dq_reasons", F.filter(reasons, lambda reason: reason.isNotNull()))
        .withColumn("_batch_date", F.to_date(F.lit(batch_date)))
    )


def _blank_to_null_expr(expression: str) -> Column:
    trimmed = F.trim(F.expr(expression))
    return F.when(F.length(trimmed) == 0, F.lit(None).cast("string")).otherwise(trimmed)


def split_answers(answers: DataFrame) -> tuple[DataFrame, DataFrame]:
    quarantine = answers.filter(F.size("dq_reasons") > 0).select(
        "survey_id",
        "emp_id",
        "question_id",
        "dimension",
        "numeric_score",
        "written_answer",
        "scale_min",
        "scale_max",
        "dq_reasons",
        "_batch_date",
        "_source_file",
    )
    valid = (
        answers.filter(F.size("dq_reasons") == 0)
        .select(
            "survey_id",
            "emp_id",
            "question_id",
            "dimension",
            "numeric_score",
            "written_answer",
            "has_written_comment",
            "scale_min",
            "scale_max",
            "survey_wave",
            "submitted_date",
            "_batch_date",
            "_source_file",
        )
        .withColumn("_silver_updated_at", F.current_timestamp())
    )
    return valid, quarantine


def transform_surveys(
    spark: SparkSession,
    batch_date: str,
    lakehouse_root: str | None = None,
    run_id: str | None = None,
) -> dict[str, int]:
    """Build the two survey Silver tables (+ quarantines) for one batch date."""
    root = get_lakehouse_root(lakehouse_root)
    resolved_run_id = run_id or default_run_id(batch_date)
    audit_path = join_path(root, "dq", "dq_audit_results")
    paths = {
        "responses": join_path(root, "silver", "silver_survey_responses"),
        "answers": join_path(root, "silver", "silver_survey_answers"),
        "q_responses": join_path(root, "silver_quarantine", "survey_responses"),
        "q_answers": join_path(root, "silver_quarantine", "survey_answers"),
    }

    bronze = spark.read.format("delta").load(join_path(root, "bronze", "employee_surveys"))
    questions = spark.read.format("delta").load(join_path(root, "bronze", "survey_questions"))
    source = bronze.filter(F.col("_batch_date") == F.to_date(F.lit(batch_date)))

    deduped = deduplicate_responses(parse_responses(source)).cache()
    valid_resp, quarantine_resp = split_responses(deduped, batch_date)
    answers = explode_answers(deduped, questions, batch_date)
    valid_ans, quarantine_ans = split_answers(answers)

    write_daily_partition(valid_resp, paths["responses"], batch_date)
    write_quarantine(spark, quarantine_resp, paths["q_responses"], batch_date)
    write_daily_partition(valid_ans, paths["answers"], batch_date)
    write_quarantine(spark, quarantine_ans, paths["q_answers"], batch_date)

    today = F.col("_batch_date") == F.to_date(F.lit(batch_date))

    def load(key: str) -> DataFrame:
        return spark.read.format("delta").load(paths[key]).filter(today)

    resp, ans = load("responses"), load("answers")
    source_count = source.count()
    resp_valid, resp_quar = resp.count(), load("q_responses").count()
    resp_deduped = source_count - resp_valid - resp_quar
    ans_valid, ans_quar = ans.count(), load("q_answers").count()
    ans_source = ans_valid + ans_quar  # every exploded answer lands in exactly one table

    run = {"run_id": resolved_run_id, "batch_date": batch_date}
    tr, ta = "silver_survey_responses", "silver_survey_answers"
    results = [
        check_not_null(resp, "survey_id", table_name=tr, severity="ERROR", layer="silver", **run),
        check_unique_key(resp, ["survey_id"], table_name=tr, layer="silver", **run),
        check_value_range(
            resp,
            "enps_score",
            min_value=ENPS_MIN,
            max_value=ENPS_MAX,
            table_name=tr,
            layer="silver",
            **run,
        ),
        check_accepted_values(
            resp,
            "enps_category",
            ENPS_CATEGORIES,
            allow_null=False,
            table_name=tr,
            layer="silver",
            **run,
        ),
        check_reconciliation(
            source_count, resp_valid, resp_quar, resp_deduped, table_name=tr, **run
        ),
        check_quarantine_ratio(resp_valid, resp_quar, table_name=tr, **run),
        check_unique_key(ans, ["survey_id", "question_id"], table_name=ta, layer="silver", **run),
        check_row_condition(
            ans,
            "numeric_score < scale_min OR numeric_score > scale_max",
            check_name="score_within_scale",
            table_name=ta,
            layer="silver",
            severity="ERROR",
            **run,
        ),
        check_reconciliation(ans_source, ans_valid, ans_quar, 0, table_name=ta, **run),
        check_quarantine_ratio(ans_valid, ans_quar, table_name=ta, **run),
        check_row_condition(
            ans,
            "NOT has_written_comment",
            check_name="missing_written_comment",
            table_name=ta,
            layer="silver",
            severity="WARN",
            **run,
        ),
    ]
    write_audit_results(spark, results, audit_path)
    enforce_dq_gate(results)
    deduped.unpersist()

    return {
        "source": source_count,
        "responses_valid": resp_valid,
        "responses_quarantined": resp_quar,
        "responses_deduplicated": resp_deduped,
        "answers_valid": ans_valid,
        "answers_quarantined": ans_quar,
    }


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Build silver_survey_responses/answers.")
    parser.add_argument("--batch-date", required=True, help="Logical batch date (YYYY-MM-DD).")
    parser.add_argument("--lakehouse-root", default=None, help="Override Lakehouse root path.")
    parser.add_argument("--run-id", default=None, help="Orchestrator run identifier.")
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    spark = get_spark_session("silver-transform-surveys")
    try:
        c = transform_surveys(spark, args.batch_date, args.lakehouse_root, args.run_id)
        print(
            f"[silver] surveys batch_date={args.batch_date} source={c['source']} "
            f"responses valid={c['responses_valid']} quarantined={c['responses_quarantined']} "
            f"deduplicated={c['responses_deduplicated']} | "
            f"answers valid={c['answers_valid']} quarantined={c['answers_quarantined']}"
        )
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
