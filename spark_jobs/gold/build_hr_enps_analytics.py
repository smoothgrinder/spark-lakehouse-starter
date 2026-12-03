"""Gold data mart builder for `gold_hr_enps_analytics`.

Implements the `gold_hr_enps_analytics` contract from `docs/STUDENT_ASSIGNMENT.md`
(Section 4.2.C), `docs/SANITY_CHECKS.md` (Section 2.1), and `docs/architecture.md`
(Section 3.3):
- Grain / Primary Key: `(department, seniority_level, work_mode, survey_wave)`
- Point-in-time SCD Type 2 joins:
  - Survey responses are joined to `silver_employees_scd2` using the half-open interval
    `to_date(submitted_at) >= valid_from AND to_date(submitted_at) < valid_to` so each
    respondent is attributed to their exact department/seniority/work_mode at submission.
  - Segment attrition rates (`voluntary_attrition_rate`, `involuntary_attrition_rate` in
    `[0.0, 1.0]`) are computed from the point-in-time employee snapshot valid on `batch_date`
    (`valid_from <= batch_date AND batch_date < valid_to`).
- Metrics:
  - `respondent_count`, `enps_score = ((Promoters - Detractors) / Total Respondents) * 100`
  - Average score per Likert driver (`Q02` `avg_work_life_balance` .. `Q10` `avg_recognition`)
  - `voluntary_attrition_rate`, `involuntary_attrition_rate`
  - Weighted rollup helper counts (`promoter_count`, `passive_count`, `detractor_count`,
    `segment_headcount`, `voluntary_churn_count`, `involuntary_churn_count`) for accurate
    filtering in Streamlit.
- Handles pre-Wave-1 dates (0 survey rows before `2026-01-09`) gracefully with an empty
  schema-valid Delta table and persists hard DQ checks to `dq/dq_audit_results`.
"""

from __future__ import annotations

import argparse
import uuid

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from dq.checks import check_unique_key
from dq.framework import (
    build_dq_result,
    check_expected_columns,
    check_not_null,
    enforce_dq_gate,
    write_audit_results,
)
from spark_jobs.common.io import parse_batch_date, write_delta_overwrite
from spark_jobs.common.spark_session import (
    get_lakehouse_root,
    get_spark_session,
    join_path,
)

DRIVER_QUESTIONS: tuple[tuple[str, str], ...] = (
    ("Q02", "avg_work_life_balance"),
    ("Q03", "avg_compensation_fairness"),
    ("Q04", "avg_manager_support"),
    ("Q05", "avg_career_growth"),
    ("Q06", "avg_role_clarity"),
    ("Q07", "avg_team_collaboration"),
    ("Q08", "avg_tools_and_processes"),
    ("Q09", "avg_leadership_vision"),
    ("Q10", "avg_recognition"),
)

GOLD_HR_ENPS_PK: tuple[str, ...] = (
    "department",
    "seniority_level",
    "work_mode",
    "survey_wave",
)

GOLD_HR_ENPS_REQUIRED_COLUMNS: tuple[str, ...] = (
    *GOLD_HR_ENPS_PK,
    "respondent_count",
    "enps_score",
    *(col_name for _, col_name in DRIVER_QUESTIONS),
    "voluntary_attrition_rate",
    "involuntary_attrition_rate",
)

GOLD_HR_ENPS_COLUMNS: tuple[str, ...] = (
    *GOLD_HR_ENPS_REQUIRED_COLUMNS,
    "promoter_count",
    "passive_count",
    "detractor_count",
    "segment_headcount",
    "voluntary_churn_count",
    "involuntary_churn_count",
    "_batch_date",
    "_gold_updated_at",
)


def build_hr_enps_analytics(
    spark: SparkSession,
    batch_date: str,
    lakehouse_root: str | None = None,
    run_id: str | None = None,
) -> DataFrame:
    """Build `gold/gold_hr_enps_analytics` idempotently up to `batch_date`."""
    iso_date = parse_batch_date(batch_date).isoformat()
    resolved_lakehouse = get_lakehouse_root(lakehouse_root)
    resolved_run_id = run_id or f"gold-hr-enps-{iso_date}-{uuid.uuid4().hex[:8]}"

    responses_path = join_path(resolved_lakehouse, "silver", "silver_survey_responses")
    answers_path = join_path(resolved_lakehouse, "silver", "silver_survey_answers")
    employees_path = join_path(resolved_lakehouse, "silver", "silver_employees_scd2")
    gold_path = join_path(resolved_lakehouse, "gold", "gold_hr_enps_analytics")
    audit_path = join_path(resolved_lakehouse, "dq", "dq_audit_results")

    cutoff_date = F.to_date(F.lit(iso_date))

    responses_df = (
        spark.read.format("delta")
        .load(responses_path)
        .filter(F.col("_batch_date") <= cutoff_date)
        .select(
            F.col("survey_id"),
            F.col("emp_id").alias("_resp_emp_id"),
            F.col("survey_wave"),
            F.to_date(F.col("submitted_at")).alias("_submitted_date"),
            F.col("enps_category"),
        )
    )

    answers_df = (
        spark.read.format("delta")
        .load(answers_path)
        .filter(F.col("_batch_date") <= cutoff_date)
        .filter(F.col("question_id").isin(*(qid for qid, _ in DRIVER_QUESTIONS)))
        .select(
            F.col("survey_id").alias("_ans_survey_id"),
            F.col("question_id"),
            F.col("numeric_score").cast("double").alias("numeric_score"),
        )
    )

    employees_scd2_df = spark.read.format("delta").load(employees_path)
    emp_for_join = employees_scd2_df.select(
        F.col("emp_id").alias("_emp_id"),
        F.col("department"),
        F.col("seniority_level"),
        F.col("work_mode"),
        F.col("valid_from"),
        F.col("valid_to"),
    )

    # Point-in-time SCD2 join using half-open [valid_from, valid_to) intervals.
    resp_with_emp = responses_df.join(
        F.broadcast(emp_for_join),
        (responses_df["_resp_emp_id"] == emp_for_join["_emp_id"])
        & (responses_df["_submitted_date"] >= emp_for_join["valid_from"])
        & (responses_df["_submitted_date"] < emp_for_join["valid_to"]),
        how="inner",
    ).select(
        "survey_id",
        "department",
        "seniority_level",
        "work_mode",
        "survey_wave",
        "enps_category",
    )

    enps_agg = (
        resp_with_emp.groupBy("department", "seniority_level", "work_mode", "survey_wave")
        .agg(
            F.count(F.lit(1)).cast("bigint").alias("respondent_count"),
            F.sum(F.when(F.col("enps_category") == F.lit("Promoter"), F.lit(1)).otherwise(F.lit(0)))
            .cast("bigint")
            .alias("promoter_count"),
            F.sum(F.when(F.col("enps_category") == F.lit("Passive"), F.lit(1)).otherwise(F.lit(0)))
            .cast("bigint")
            .alias("passive_count"),
            F.sum(
                F.when(F.col("enps_category") == F.lit("Detractor"), F.lit(1)).otherwise(F.lit(0))
            )
            .cast("bigint")
            .alias("detractor_count"),
        )
        .withColumn(
            "enps_score",
            F.when(
                F.col("respondent_count") > 0,
                F.round(
                    (
                        (F.col("promoter_count") - F.col("detractor_count")).cast("double")
                        / F.col("respondent_count").cast("double")
                    )
                    * F.lit(100.0),
                    2,
                ),
            ).otherwise(F.lit(None).cast("double")),
        )
    )

    # Aggregate Q02-Q10 driver averages for the matched survey cohort.
    drivers_agg = (
        resp_with_emp.select(
            "survey_id", "department", "seniority_level", "work_mode", "survey_wave"
        )
        .join(answers_df, F.col("survey_id") == F.col("_ans_survey_id"), how="left")
        .groupBy("department", "seniority_level", "work_mode", "survey_wave")
        .agg(
            *[
                F.round(
                    F.avg(
                        F.when(
                            F.col("question_id") == F.lit(qid),
                            F.col("numeric_score"),
                        )
                    ),
                    2,
                ).alias(col_name)
                for qid, col_name in DRIVER_QUESTIONS
            ]
        )
    )

    # Point-in-time attrition rates per (department, seniority_level, work_mode) as of batch_date.
    emp_as_of_batch = employees_scd2_df.filter(
        (F.col("valid_from") <= cutoff_date) & (cutoff_date < F.col("valid_to"))
    )
    attrition_agg = (
        emp_as_of_batch.groupBy("department", "seniority_level", "work_mode")
        .agg(
            F.countDistinct("emp_id").cast("bigint").alias("segment_headcount"),
            F.sum(
                F.when(
                    (~F.col("is_active")) & (F.lower(F.col("churn_type")) == F.lit("voluntary")),
                    F.lit(1),
                ).otherwise(F.lit(0))
            )
            .cast("bigint")
            .alias("voluntary_churn_count"),
            F.sum(
                F.when(
                    (~F.col("is_active")) & (F.lower(F.col("churn_type")) == F.lit("involuntary")),
                    F.lit(1),
                ).otherwise(F.lit(0))
            )
            .cast("bigint")
            .alias("involuntary_churn_count"),
        )
        .withColumn(
            "voluntary_attrition_rate",
            F.when(
                F.col("segment_headcount") > 0,
                F.round(
                    F.col("voluntary_churn_count").cast("double")
                    / F.col("segment_headcount").cast("double"),
                    4,
                ),
            ).otherwise(F.lit(0.0)),
        )
        .withColumn(
            "involuntary_attrition_rate",
            F.when(
                F.col("segment_headcount") > 0,
                F.round(
                    F.col("involuntary_churn_count").cast("double")
                    / F.col("segment_headcount").cast("double"),
                    4,
                ),
            ).otherwise(F.lit(0.0)),
        )
    )

    gold_df = (
        enps_agg.join(
            drivers_agg,
            on=["department", "seniority_level", "work_mode", "survey_wave"],
            how="left",
        )
        .join(
            F.broadcast(attrition_agg),
            on=["department", "seniority_level", "work_mode"],
            how="left",
        )
        .withColumn("segment_headcount", F.coalesce(F.col("segment_headcount"), F.lit(0)))
        .withColumn("voluntary_churn_count", F.coalesce(F.col("voluntary_churn_count"), F.lit(0)))
        .withColumn(
            "involuntary_churn_count", F.coalesce(F.col("involuntary_churn_count"), F.lit(0))
        )
        .withColumn(
            "voluntary_attrition_rate",
            F.coalesce(F.col("voluntary_attrition_rate"), F.lit(0.0)),
        )
        .withColumn(
            "involuntary_attrition_rate",
            F.coalesce(F.col("involuntary_attrition_rate"), F.lit(0.0)),
        )
        .withColumn("_batch_date", cutoff_date)
        .withColumn("_gold_updated_at", F.current_timestamp())
        .select(*GOLD_HR_ENPS_COLUMNS)
    )

    write_delta_overwrite(gold_df, gold_path)

    persisted_df = spark.read.format("delta").load(gold_path)
    total_rows = persisted_df.count()
    invalid_enps_bounds = persisted_df.filter(
        F.col("enps_score").isNull()
        | (F.col("enps_score") < F.lit(-100.0))
        | (F.col("enps_score") > F.lit(100.0))
    ).count()
    invalid_attrition_bounds = persisted_df.filter(
        (F.col("voluntary_attrition_rate") < F.lit(0.0))
        | (F.col("voluntary_attrition_rate") > F.lit(1.0))
        | (F.col("involuntary_attrition_rate") < F.lit(0.0))
        | (F.col("involuntary_attrition_rate") > F.lit(1.0))
    ).count()

    dq_results = [
        check_expected_columns(
            persisted_df,
            GOLD_HR_ENPS_REQUIRED_COLUMNS,
            run_id=resolved_run_id,
            batch_date=iso_date,
            layer="gold",
            table_name="gold_hr_enps_analytics",
            severity="ERROR",
        ),
        *[
            check_not_null(
                persisted_df,
                pk_col,
                run_id=resolved_run_id,
                batch_date=iso_date,
                layer="gold",
                table_name="gold_hr_enps_analytics",
                severity="ERROR",
            )
            for pk_col in GOLD_HR_ENPS_PK
        ],
        check_unique_key(
            persisted_df,
            GOLD_HR_ENPS_PK,
            run_id=resolved_run_id,
            batch_date=iso_date,
            layer="gold",
            table_name="gold_hr_enps_analytics",
            severity="ERROR",
        ),
        build_dq_result(
            run_id=resolved_run_id,
            batch_date=iso_date,
            layer="gold",
            table_name="gold_hr_enps_analytics",
            check_name="enps_score_bounds",
            severity="ERROR",
            passed=invalid_enps_bounds == 0,
            failed_count=invalid_enps_bounds,
            total_count=total_rows,
        ),
        build_dq_result(
            run_id=resolved_run_id,
            batch_date=iso_date,
            layer="gold",
            table_name="gold_hr_enps_analytics",
            check_name="attrition_rate_bounds",
            severity="ERROR",
            passed=invalid_attrition_bounds == 0,
            failed_count=invalid_attrition_bounds,
            total_count=total_rows,
        ),
    ]

    write_audit_results(spark, dq_results, audit_path)
    enforce_dq_gate(dq_results)

    return persisted_df


def run(
    spark: SparkSession,
    batch_date: str,
    lakehouse_root: str | None = None,
    run_id: str | None = None,
) -> DataFrame:
    """Entrypoint building `gold/gold_hr_enps_analytics`."""
    gold_df = build_hr_enps_analytics(
        spark,
        batch_date=batch_date,
        lakehouse_root=lakehouse_root,
        run_id=run_id,
    )
    print(f"Gold hr_enps_analytics complete for batch_date={batch_date}: rows={gold_df.count()}")
    return gold_df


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
