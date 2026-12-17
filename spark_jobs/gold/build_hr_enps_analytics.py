"""Gold mart: `gold/gold_hr_enps_analytics`, grain
`(department, seniority_level, work_mode, survey_wave)`, plus its comment drill-down
`gold/gold_survey_comments`, grain `(survey_id, question_id)`.

Inputs (Silver): `silver_survey_responses`, `silver_survey_answers`, `silver_employees_scd2`.

Definitions (agreed in `docs/GOLD_HANDOFF.md`, formulas in `docs/SANITY_CHECKS.md` §2):
- `survey_wave`: derived from the data, not from hard-coded dates. The distinct survey days are
  sorted and a new wave starts when the gap to the previous survey day is more than 7 days.
- Respondent attributes come from the SCD2 version valid on the submission date
  (`valid_from <= date < valid_to`). A respondent without a version is kept as `Unknown`.
- `respondent_count`: responses with `enps_score` in 0-10. Out-of-range scores (-1, 11) are not
  respondents: they count in neither the eNPS nor the driver averages.
- `enps_score` = (promoters 9-10 minus detractors 0-6) / respondents * 100. Passives (7-8) only
  count in the denominator. NULL for a group without respondents.
- `avg_q02` ... `avg_q10`: average `numeric_score` of the valid answers of those respondents.
- `headcount`: employees active on the first day of the wave, grouped by that day's version.
- `voluntary_leavers` / `involuntary_leavers`: those of them whose `termination_date` is in
  `[wave_start, next_wave_start)`; the last wave runs up to and including `batch_date`. Rates are
  leavers / headcount * 100 for that window. Windows differ in length, so the rates are not
  annualized and are not directly comparable between waves.
- `gold_survey_comments`: one row per non-blank written answer, with the same point-in-time
  attributes. The dashboard may only read Gold and needs filterable comments; `emp_id` is left
  out on purpose so that comments are not shown next to an employee identifier.

Idempotency: both tables are rebuilt from Silver as of `batch_date` (submissions, SCD2 versions
and terminations up to that date) and fully overwritten. Before the first survey wave both tables
are written empty, so their schema always exists for the DQ gate and the dashboard.
"""

from __future__ import annotations

import argparse
import uuid

from delta.tables import DeltaTable
from pyspark.sql import Column, DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from spark_jobs.common.spark_session import get_lakehouse_root, get_spark_session, join_path

TABLE_NAME = "gold_hr_enps_analytics"
COMMENTS_TABLE = "gold_survey_comments"
WAVE_GAP_DAYS = 7
UNKNOWN = "Unknown"
ATTRIBUTES = ("department", "seniority_level", "work_mode")
GRAIN = (*ATTRIBUTES, "survey_wave")
DRIVER_QUESTIONS = tuple(f"Q{i:02d}" for i in range(2, 11))
DRIVER_COLUMNS = tuple(f"avg_{q.lower()}" for q in DRIVER_QUESTIONS)
COUNT_COLUMNS = (
    "respondent_count",
    "promoter_count",
    "passive_count",
    "detractor_count",
    "headcount",
    "voluntary_leavers",
    "involuntary_leavers",
)
OUTPUT_COLUMNS = (
    *GRAIN,
    "respondent_count",
    "promoter_count",
    "passive_count",
    "detractor_count",
    "enps_score",
    *DRIVER_COLUMNS,
    "headcount",
    "voluntary_leavers",
    "involuntary_leavers",
    "voluntary_attrition_rate",
    "involuntary_attrition_rate",
)
COMMENT_COLUMNS = (
    "survey_id",
    "question_id",
    "dimension",
    "survey_wave",
    "submitted_date",
    *ATTRIBUTES,
    "enps_category",
    "numeric_score",
    "written_answer",
)
RESPONSES_SCHEMA = (
    "survey_id string, emp_id string, submitted_ts timestamp, enps_score int, enps_category string"
)
ANSWERS_SCHEMA = (
    "survey_id string, question_id string, dimension string, numeric_score int, "
    "written_answer string, has_written_comment boolean"
)


def _safe_pct(numerator: Column, denominator: Column) -> Column:
    return F.when(denominator != 0, F.round(numerator / denominator * 100, 2))


def _count_if(condition: Column) -> Column:
    return F.count(F.when(condition, F.lit(1)))


def survey_waves(responses: DataFrame, as_of: Column) -> DataFrame:
    """One row per survey day: `submitted_date, survey_wave, wave_start, next_wave_start`."""
    # Global windows are fine here: there are only a few survey days per wave.
    by_day = Window.orderBy("submitted_date")
    days = (
        responses.select(F.to_date("submitted_ts").alias("submitted_date"))
        .filter(F.col("submitted_date") <= as_of)
        .distinct()
        .withColumn("_gap", F.datediff("submitted_date", F.lag("submitted_date").over(by_day)))
        .withColumn(
            "survey_wave",
            F.sum(F.when(F.col("_gap") > WAVE_GAP_DAYS, 1).otherwise(0)).over(
                by_day.rowsBetween(Window.unboundedPreceding, Window.currentRow)
            )
            + 1,
        )
    )
    waves = (
        days.groupBy("survey_wave")
        .agg(F.min("submitted_date").alias("wave_start"))
        .withColumn(
            "next_wave_start",
            F.coalesce(
                F.lead("wave_start").over(Window.orderBy("survey_wave")), F.date_add(as_of, 1)
            ),
        )
    )
    return days.join(waves, "survey_wave").select(
        "submitted_date",
        F.col("survey_wave").cast("int").alias("survey_wave"),
        "wave_start",
        "next_wave_start",
    )


def enrich_responses(responses: DataFrame, scd2: DataFrame, waves: DataFrame) -> DataFrame:
    """Attach the wave and the employee attributes valid on the submission date."""
    dated = responses.select(
        "survey_id",
        "emp_id",
        "enps_score",
        "enps_category",
        F.to_date("submitted_ts").alias("submitted_date"),
    ).join(F.broadcast(waves.select("submitted_date", "survey_wave")), "submitted_date")
    versions = scd2.select(F.col("emp_id").alias("_emp_id"), *ATTRIBUTES, "valid_from", "valid_to")
    joined = dated.join(
        versions,
        (F.col("emp_id") == F.col("_emp_id"))
        & (F.col("submitted_date") >= F.col("valid_from"))
        & (F.col("submitted_date") < F.col("valid_to")),
        "left",
    )
    return joined.select(
        "survey_id",
        "submitted_date",
        "survey_wave",
        "enps_score",
        "enps_category",
        *[F.coalesce(F.col(c), F.lit(UNKNOWN)).alias(c) for c in ATTRIBUTES],
    )


def survey_metrics(enriched: DataFrame, answers: DataFrame) -> DataFrame:
    """Respondent counts, eNPS and driver averages per grain key."""
    respondents = enriched.filter(F.col("enps_score").between(0, 10))
    score = F.col("enps_score")
    counts = respondents.groupBy(*GRAIN).agg(
        F.count(F.lit(1)).alias("respondent_count"),
        _count_if(score >= 9).alias("promoter_count"),
        _count_if(score.between(7, 8)).alias("passive_count"),
        _count_if(score <= 6).alias("detractor_count"),
    )
    drivers = (
        answers.filter(F.col("question_id").isin(*DRIVER_QUESTIONS))
        .select("survey_id", "question_id", "numeric_score")
        .join(respondents.select("survey_id", *GRAIN), "survey_id")
        .groupBy(*GRAIN)
        .pivot("question_id", list(DRIVER_QUESTIONS))
        .agg(F.round(F.avg("numeric_score"), 2))
    )
    for question, column in zip(DRIVER_QUESTIONS, DRIVER_COLUMNS, strict=True):
        drivers = drivers.withColumnRenamed(question, column)
    return counts.join(drivers, list(GRAIN), "left")


def attrition_metrics(scd2: DataFrame, waves: DataFrame, as_of: Column) -> DataFrame:
    """Headcount on the first day of each wave and who of them left before the next wave."""
    bounds = waves.select("survey_wave", "wave_start", "next_wave_start").distinct()
    active = scd2.join(
        F.broadcast(bounds),
        (F.col("valid_from") <= F.col("wave_start")) & (F.col("wave_start") < F.col("valid_to")),
    ).filter(F.col("is_active"))
    # The departure is recorded on a later SCD2 version than the one valid at wave start.
    departures = (
        scd2.filter(F.col("termination_date") <= as_of)
        .groupBy("emp_id")
        .agg(
            F.max_by("termination_date", "valid_from").alias("_left_on"),
            F.max_by("churn_type", "valid_from").alias("_churn_type"),
        )
    )
    left_in_window = (F.col("_left_on") >= F.col("wave_start")) & (
        F.col("_left_on") < F.col("next_wave_start")
    )
    return (
        active.select("emp_id", *GRAIN, "wave_start", "next_wave_start")
        .join(departures, "emp_id", "left")
        .groupBy(
            *[F.coalesce(F.col(c), F.lit(UNKNOWN)).alias(c) for c in ATTRIBUTES], "survey_wave"
        )
        .agg(
            F.count(F.lit(1)).alias("headcount"),
            _count_if(left_in_window & (F.col("_churn_type") == "voluntary")).alias(
                "voluntary_leavers"
            ),
            _count_if(left_in_window & (F.col("_churn_type") == "involuntary")).alias(
                "involuntary_leavers"
            ),
        )
    )


def _as_of_inputs(
    responses: DataFrame, scd2: DataFrame, as_of: Column
) -> tuple[DataFrame, DataFrame]:
    return (
        responses.filter(F.to_date("submitted_ts") <= as_of),
        scd2.filter(F.col("valid_from") <= as_of),
    )


def build(responses: DataFrame, answers: DataFrame, scd2: DataFrame, batch_date: str) -> DataFrame:
    """Combine the survey and attrition metrics on the mart's grain."""
    as_of = F.to_date(F.lit(batch_date))
    responses, scd2 = _as_of_inputs(responses, scd2, as_of)
    waves = survey_waves(responses, as_of)
    surveys = survey_metrics(enrich_responses(responses, scd2, waves), answers)
    combined = surveys.join(attrition_metrics(scd2, waves, as_of), list(GRAIN), "full_outer")
    return (
        combined.fillna(0, subset=list(COUNT_COLUMNS))
        .withColumn(
            "enps_score",
            _safe_pct(
                F.col("promoter_count") - F.col("detractor_count"), F.col("respondent_count")
            ),
        )
        .withColumn(
            "voluntary_attrition_rate", _safe_pct(F.col("voluntary_leavers"), F.col("headcount"))
        )
        .withColumn(
            "involuntary_attrition_rate",
            _safe_pct(F.col("involuntary_leavers"), F.col("headcount")),
        )
        .select(*OUTPUT_COLUMNS)
    )


def build_comments(
    responses: DataFrame, answers: DataFrame, scd2: DataFrame, batch_date: str
) -> DataFrame:
    """Non-blank written answers with their wave and point-in-time attributes (no `emp_id`)."""
    as_of = F.to_date(F.lit(batch_date))
    responses, scd2 = _as_of_inputs(responses, scd2, as_of)
    enriched = enrich_responses(responses, scd2, survey_waves(responses, as_of))
    return (
        answers.filter(F.col("has_written_comment"))
        .select("survey_id", "question_id", "dimension", "numeric_score", "written_answer")
        .join(enriched.drop("enps_score"), "survey_id")
        .select(*COMMENT_COLUMNS)
    )


def run(
    spark: SparkSession,
    batch_date: str,
    lakehouse_root: str | None = None,
    run_id: str | None = None,
) -> DataFrame:
    """Rebuild both Gold tables as of `batch_date` (full overwrite); returns the mart."""
    lakehouse = get_lakehouse_root(lakehouse_root)
    run_id = run_id or f"manual_{uuid.uuid4().hex[:8]}"

    def silver(table: str, empty_schema: str | None = None) -> DataFrame:
        path = join_path(lakehouse, "silver", table)
        # The survey tables do not exist until the first survey wave (2026-01-09).
        if empty_schema is not None and not DeltaTable.isDeltaTable(spark, path):
            return spark.createDataFrame([], empty_schema)
        return spark.read.format("delta").load(path)

    def write(df: DataFrame, table: str) -> DataFrame:
        path = join_path(lakehouse, "gold", table)
        (
            df.select(
                "*",
                F.to_date(F.lit(batch_date)).alias("_as_of_date"),
                F.lit(run_id).alias("_run_id"),
                F.current_timestamp().alias("_gold_updated_at"),
            )
            .write.format("delta")
            .mode("overwrite")
            .option("overwriteSchema", "true")
            .save(path)
        )
        return spark.read.format("delta").load(path)

    responses = silver("silver_survey_responses", RESPONSES_SCHEMA)
    answers = silver("silver_survey_answers", ANSWERS_SCHEMA)
    scd2 = silver("silver_employees_scd2")
    write(build_comments(responses, answers, scd2, batch_date), COMMENTS_TABLE)
    return write(build(responses, answers, scd2, batch_date), TABLE_NAME)


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Build gold_hr_enps_analytics.")
    parser.add_argument("--batch-date", required=True, help="Logical batch date (YYYY-MM-DD).")
    parser.add_argument("--lakehouse-root", default=None, help="Override Lakehouse root path.")
    parser.add_argument("--run-id", default=None, help="Orchestrator run identifier.")
    return parser.parse_args()


if __name__ == "__main__":
    args = parse_args()
    spark = get_spark_session("gold-hr-enps-analytics")
    try:
        run(spark, args.batch_date, args.lakehouse_root, args.run_id)
    finally:
        spark.stop()
