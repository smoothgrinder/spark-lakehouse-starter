"""Gold ML feature table: `gold/gold_employee_churn_features`, grain `emp_id`.

A leak-free point-in-time snapshot on `SNAPSHOT_DATE` (2026-01-17, the end of survey wave 1).
Features use only data up to the snapshot; the label looks 90 days ahead.

Inputs (Silver): `silver_employees_scd2`, `silver_timesheets`, `silver_survey_responses`,
`silver_survey_answers`. Definitions: `docs/GOLD_HANDOFF.md`.

- Population: employees whose SCD2 version valid on the snapshot date (half-open interval
  `valid_from <= snapshot < valid_to`) has `is_active = true`. All attributes (`department`,
  `seniority_level`, `work_mode`, `distance_km`, `manager_id`, `hourly_rate_eur`, dates) come from
  **that version**, never from `is_current`, which already contains later changes such as the
  termination itself (leakage).
- `compa_ratio` = `hourly_rate_eur` / median `hourly_rate_eur` of the population in the same
  `(department, seniority_level)`, rounded to 4.
- `tenure_years` = days since `hire_date` / 365.25 (2 dp); `months_since_promotion` = months since
  `last_promotion_date`, or since `hire_date` if never promoted (1 dp).
- Timesheets with `work_date <= snapshot`: `avg_daily_hours` = hours / distinct work days (NULL if
  none), `weekend_work_days` = distinct Saturday/Sunday work days (0 if none).
- Survey: the employee's latest response submitted on or before the snapshot (wave 1).
  `has_survey_response`; `enps_score` (NULL if outside 0–10, e.g. the -1 placeholder);
  `q02` … `q10` = that response's `numeric_score` per question.
- Label `churned_within_quarter` = 1 if a `termination_date` known by `batch_date` (any SCD2 version
  with `valid_from <= batch_date`, termination `<= batch_date`) falls in
  `(snapshot, snapshot + 90 days]`, else 0. `label_complete` = `batch_date >= snapshot + 90 days`
  (2026-04-17); before that, later leavers are still labelled 0.

Runs before the snapshot date write nothing (the snapshot does not exist yet). From the snapshot
on, the table is rebuilt as of `batch_date` and fully overwritten: the features never change, only
the label fills in until it is complete, so re-running a date gives the same table.
"""

from __future__ import annotations

import argparse
import uuid
from datetime import date, timedelta

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from spark_jobs.common.spark_session import get_lakehouse_root, get_spark_session, join_path

TABLE_NAME = "gold_employee_churn_features"
SNAPSHOT_DATE = "2026-01-17"
LABEL_HORIZON_DAYS = 90
QUESTIONS = tuple(f"Q{i:02d}" for i in range(2, 11))  # Q02 … Q10 (Q01 is the eNPS question)
OUTPUT_COLUMNS = (
    "emp_id",
    "snapshot_date",
    "department",
    "seniority_level",
    "work_mode",
    "distance_km",
    "manager_id",
    "hourly_rate_eur",
    "compa_ratio",
    "tenure_years",
    "months_since_promotion",
    "avg_daily_hours",
    "weekend_work_days",
    "has_survey_response",
    "enps_score",
    *(q.lower() for q in QUESTIONS),
    "churned_within_quarter",
    "label_complete",
)


def population(scd2: DataFrame, snapshot_date: str) -> DataFrame:
    """Active employees on the snapshot date, with the attributes of the version valid then."""
    snap = F.to_date(F.lit(snapshot_date))
    return scd2.filter(
        (F.col("valid_from") <= snap) & (F.col("valid_to") > snap) & F.col("is_active")
    ).select(
        "emp_id",
        "department",
        "seniority_level",
        "work_mode",
        "distance_km",
        "manager_id",
        "hourly_rate_eur",
        "hire_date",
        "last_promotion_date",
    )


def with_profile_features(pop: DataFrame, snapshot_date: str) -> DataFrame:
    """Add `compa_ratio`, `tenure_years` and `months_since_promotion`."""
    snap = F.to_date(F.lit(snapshot_date))
    medians = pop.groupBy("department", "seniority_level").agg(
        F.median("hourly_rate_eur").alias("_peer_median")
    )
    return (
        pop.join(medians, ["department", "seniority_level"], "left")
        .withColumn(
            "compa_ratio",
            F.when(
                F.col("_peer_median") > 0,
                F.round(F.col("hourly_rate_eur") / F.col("_peer_median"), 4),
            ),
        )
        .withColumn("tenure_years", F.round(F.datediff(snap, F.col("hire_date")) / 365.25, 2))
        .withColumn(
            "months_since_promotion",
            F.round(
                F.months_between(
                    snap, F.coalesce(F.col("last_promotion_date"), F.col("hire_date"))
                ),
                1,
            ),
        )
        .drop("_peer_median")
    )


def timesheet_features(timesheets: DataFrame, snapshot_date: str) -> DataFrame:
    """Average hours per work day and weekend work days, up to the snapshot."""
    snap = F.to_date(F.lit(snapshot_date))
    weekend = F.dayofweek("work_date").isin(1, 7)  # Sunday = 1, Saturday = 7
    return (
        timesheets.filter(F.col("work_date") <= snap)
        .groupBy("emp_id")
        .agg(
            F.sum("hours").alias("_hours"),
            F.countDistinct("work_date").alias("_days"),
            F.countDistinct(F.when(weekend, F.col("work_date"))).alias("weekend_work_days"),
        )
        .withColumn("avg_daily_hours", F.round(F.col("_hours") / F.col("_days"), 2))
        .select("emp_id", "avg_daily_hours", "weekend_work_days")
    )


def survey_features(responses: DataFrame, answers: DataFrame, snapshot_date: str) -> DataFrame:
    """The latest response per employee submitted up to the snapshot, with Q02–Q10 scores."""
    snap = F.to_date(F.lit(snapshot_date))
    latest = Window.partitionBy("emp_id").orderBy(
        F.col("submitted_ts").desc(), F.col("survey_id").desc()
    )
    picked = (
        responses.filter(F.to_date("submitted_ts") <= snap)
        .withColumn("_rn", F.row_number().over(latest))
        .filter(F.col("_rn") == 1)
        .select(
            "emp_id",
            "survey_id",
            F.when(F.col("enps_score").between(0, 10), F.col("enps_score")).alias("enps_score"),
        )
    )
    scores = (
        answers.filter(F.col("question_id").isin(*QUESTIONS))
        .groupBy("survey_id")
        .pivot("question_id", list(QUESTIONS))
        .agg(F.first("numeric_score"))
    )
    for q in QUESTIONS:
        scores = scores.withColumnRenamed(q, q.lower())
    return (
        picked.join(scores, "survey_id", "left")
        .withColumn("has_survey_response", F.lit(True))
        .drop("survey_id")
    )


def churn_labels(scd2: DataFrame, snapshot_date: str, batch_date: str) -> DataFrame:
    """Employees with a termination known by `batch_date` within 90 days after the snapshot."""
    snap = F.to_date(F.lit(snapshot_date))
    as_of = F.to_date(F.lit(batch_date))
    horizon_end = F.date_add(snap, LABEL_HORIZON_DAYS)
    return (
        scd2.filter(
            (F.col("valid_from") <= as_of)
            & F.col("termination_date").isNotNull()
            & (F.col("termination_date") <= as_of)
            & (F.col("termination_date") > snap)
            & (F.col("termination_date") <= horizon_end)
        )
        .select("emp_id")
        .distinct()
        .withColumn("churned_within_quarter", F.lit(1))
    )


def label_complete(snapshot_date: str, batch_date: str) -> bool:
    horizon_end = date.fromisoformat(snapshot_date) + timedelta(days=LABEL_HORIZON_DAYS)
    return date.fromisoformat(batch_date) >= horizon_end


def build(
    scd2: DataFrame,
    timesheets: DataFrame,
    responses: DataFrame,
    answers: DataFrame,
    snapshot_date: str,
    batch_date: str,
) -> DataFrame:
    """One feature row per employee active on the snapshot date, plus the label."""
    pop = with_profile_features(population(scd2, snapshot_date), snapshot_date)
    return (
        pop.join(timesheet_features(timesheets, snapshot_date), "emp_id", "left")
        .join(survey_features(responses, answers, snapshot_date), "emp_id", "left")
        .join(churn_labels(scd2, snapshot_date, batch_date), "emp_id", "left")
        .withColumn("snapshot_date", F.to_date(F.lit(snapshot_date)))
        .withColumn("weekend_work_days", F.coalesce(F.col("weekend_work_days"), F.lit(0)))
        .withColumn("has_survey_response", F.coalesce(F.col("has_survey_response"), F.lit(False)))
        .withColumn(
            "churned_within_quarter",
            F.coalesce(F.col("churned_within_quarter"), F.lit(0)).cast("int"),
        )
        .withColumn("label_complete", F.lit(label_complete(snapshot_date, batch_date)))
        .select(*OUTPUT_COLUMNS)
    )


def run(
    spark: SparkSession,
    batch_date: str,
    lakehouse_root: str | None = None,
    run_id: str | None = None,
    snapshot_date: str = SNAPSHOT_DATE,
) -> DataFrame | None:
    """Rebuild `gold/gold_employee_churn_features` as of `batch_date` (full overwrite).

    Returns None and writes nothing when `batch_date` is before the snapshot date.
    """
    if date.fromisoformat(batch_date) < date.fromisoformat(snapshot_date):
        print(f"[{TABLE_NAME}] batch {batch_date} is before snapshot {snapshot_date}; skipping")
        return None
    lakehouse = get_lakehouse_root(lakehouse_root)
    run_id = run_id or f"manual_{uuid.uuid4().hex[:8]}"

    def silver(table: str) -> DataFrame:
        return spark.read.format("delta").load(join_path(lakehouse, "silver", table))

    result = build(
        silver("silver_employees_scd2"),
        silver("silver_timesheets"),
        silver("silver_survey_responses"),
        silver("silver_survey_answers"),
        snapshot_date,
        batch_date,
    ).select(
        *OUTPUT_COLUMNS,
        F.to_date(F.lit(batch_date)).alias("_as_of_date"),
        F.lit(run_id).alias("_run_id"),
        F.current_timestamp().alias("_gold_updated_at"),
    )
    (
        result.write.format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .save(join_path(lakehouse, "gold", TABLE_NAME))
    )
    return result


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Build gold_employee_churn_features.")
    parser.add_argument("--batch-date", required=True, help="Logical batch date (YYYY-MM-DD).")
    parser.add_argument("--lakehouse-root", default=None, help="Override Lakehouse root path.")
    parser.add_argument("--run-id", default=None, help="Orchestrator run identifier.")
    parser.add_argument(
        "--snapshot-date", default=SNAPSHOT_DATE, help="Feature snapshot date (YYYY-MM-DD)."
    )
    return parser.parse_args()


if __name__ == "__main__":
    args = parse_args()
    spark = get_spark_session("gold-employee-churn-features")
    try:
        run(spark, args.batch_date, args.lakehouse_root, args.run_id, args.snapshot_date)
    finally:
        spark.stop()
