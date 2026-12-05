"""Gold NLP mart `gold_survey_comment_sentiment` (bonus: sentiment & topics on survey comments).

Every non-blank comment of a valid survey response gets a sentiment score, a label and a
topic, together with the respondent's department / seniority / work mode at submission time,
so the HR dashboard can show what employees write and how they feel, per segment and wave.

Inputs (Silver, all `_batch_date <= batch_date`):
- `silver_survey_answers.written_answer` (one row per question; `question_id`, `dimension`);
- `silver_survey_responses.overall_comment` (one per response). Only answers whose
  `survey_id` is in `silver_survey_responses` are used, so the population matches the eNPS
  respondents (answers of quarantined responses are excluded);
- `silver_employees_scd2`: attributes valid on `submitted_date` (point-in-time join).

Method (transparent, reproducible, no external model or download):
1. Tokenise: lower case, keep letters and apostrophes, split on whitespace.
2. **Sentiment** = sum of word weights from `LEXICON` (workplace vocabulary, -3 .. +3). A
   word is negated (weight x -1) when one of the two previous tokens is in `NEGATIONS`
   ("not good", "no support"). Score normalised to (-1, 1) like VADER:
   `s / sqrt(s^2 + 15)`. Label: `positive` >= 0.05, `negative` <= -0.05, else `neutral`.
3. **Topic** = the `TOPIC_KEYWORDS` topic with the most keyword hits (ties: alphabetical).
   Without hits: the question's dimension for answers, `general` for overall comments.

Idempotent: the mart is rebuilt from Silver on every run and overwritten.
"""

from __future__ import annotations

import argparse
import uuid

from delta.tables import DeltaTable
from pyspark.sql import Column, DataFrame, SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql import types as T

from dq.checks import (
    check_accepted_values,
    check_reconciliation,
    check_row_condition,
    check_unique_key,
    check_value_range,
)
from dq.framework import check_not_null, enforce_dq_gate, write_audit_results
from spark_jobs.common.spark_session import get_lakehouse_root, get_spark_session, join_path

TABLE_NAME = "gold_survey_comment_sentiment"
POSITIVE_THRESHOLD = 0.05
NORMALISATION_ALPHA = 15.0
SENTIMENT_LABELS = ("positive", "neutral", "negative")

# Workplace sentiment lexicon: weight in [-3, 3].
# fmt: off
LEXICON: dict[str, float] = {
    # positive
    "good": 1.9, "great": 3.0, "excellent": 3.0, "amazing": 3.0, "awesome": 3.0,
    "love": 3.0, "loved": 2.9, "like": 1.5, "enjoy": 2.2, "enjoying": 2.2, "happy": 2.7,
    "glad": 2.0, "satisfied": 2.0, "fair": 1.3, "fairly": 0.8, "helpful": 1.8,
    "supportive": 2.1, "support": 1.4, "supported": 1.8, "clear": 1.2, "clarity": 1.3,
    "flexible": 1.7, "flexibility": 1.7, "friendly": 2.1, "positive": 2.2, "proud": 2.2,
    "motivated": 2.0, "motivating": 2.0, "inspiring": 2.4, "appreciated": 2.3,
    "appreciate": 2.0, "valued": 2.0, "recognised": 1.8, "recognized": 1.8, "trust": 1.8,
    "respect": 1.8, "respected": 1.9, "growth": 1.2, "grow": 1.2, "learning": 1.1,
    "opportunity": 1.3, "opportunities": 1.3, "improved": 1.6, "improving": 1.4,
    "better": 1.5, "best": 3.0, "smooth": 1.4, "efficient": 1.6, "easy": 1.2,
    "collaborative": 1.8, "rewarding": 2.2, "balanced": 1.5, "competitive": 1.0,
    "thanks": 1.8, "thank": 1.6, "nice": 1.8, "fun": 2.0, "stable": 1.2, "solid": 1.3,
    "transparent": 1.6, "empowered": 2.0, "well": 1.1, "ok": 0.4, "okay": 0.4,
    "decent": 0.9, "fine": 0.8,
    # negative
    "bad": -2.5, "poor": -2.1, "terrible": -3.0, "awful": -3.0, "horrible": -3.0,
    "hate": -2.7, "worst": -3.0, "worse": -2.1, "unhappy": -2.6, "frustrated": -2.4,
    "frustrating": -2.4, "frustration": -2.2, "stress": -1.9, "stressed": -2.1,
    "stressful": -2.2, "burnout": -2.6, "exhausted": -2.4, "tired": -1.6,
    "overworked": -2.4, "overtime": -1.5, "underpaid": -2.5, "unfair": -2.3,
    "unclear": -1.6, "confusing": -1.7, "confused": -1.6, "chaotic": -2.1, "chaos": -2.1,
    "slow": -1.3, "outdated": -1.6, "broken": -2.0, "lack": -1.6, "lacking": -1.7,
    "missing": -1.3, "ignored": -2.1, "micromanagement": -2.2, "micromanaged": -2.2,
    "toxic": -2.9, "difficult": -1.5, "hard": -1.0, "problem": -1.6, "problems": -1.6,
    "issue": -1.2, "issues": -1.2, "concern": -1.2, "concerned": -1.4, "worried": -1.7,
    "disappointed": -2.2, "disappointing": -2.2, "boring": -1.8, "low": -1.1,
    "limited": -1.2, "unrealistic": -1.9, "pressure": -1.4, "inconsistent": -1.5,
    "leave": -0.9, "leaving": -1.2, "quit": -1.9, "unsure": -1.0, "nobody": -1.2,
    "never": -0.8, "too": -0.6, "less": -0.5,
}
NEGATIONS: frozenset[str] = frozenset(
    {
        "not", "no", "never", "nothing", "hardly", "barely", "without", "isn't", "aren't",
        "don't", "doesn't", "didn't", "can't", "cannot", "won't", "wasn't", "weren't",
        "isnt", "arent", "dont", "doesnt", "didnt", "cant", "wont", "wasnt", "werent",
    }
)
# Topic names reuse the survey dimension names where they overlap, so keyword topics and
# the dimension fallback form one consistent list in the dashboard.
TOPIC_KEYWORDS: dict[str, tuple[str, ...]] = {
    "work_life_balance": (
        "workload", "overtime", "hours", "deadline", "deadlines", "stress", "stressful",
        "burnout", "busy", "pressure", "balance", "overworked", "exhausted", "tired",
    ),
    "compensation": (
        "salary", "pay", "paid", "underpaid", "compensation", "bonus", "bonuses", "raise",
        "benefits", "money", "rate", "rates", "wage", "wages",
    ),
    "manager_support": (
        "manager", "managers", "management", "boss", "lead", "leader", "supervisor",
        "micromanagement", "micromanaged", "support", "supportive",
    ),
    "career_growth": (
        "career", "growth", "grow", "promotion", "promoted", "learning", "training",
        "develop", "development", "skills", "opportunity", "opportunities", "mentoring",
    ),
    "tools_and_processes": (
        "tools", "tooling", "laptop", "software", "process", "processes", "system",
        "systems", "equipment", "jira", "bureaucracy", "approval", "approvals",
    ),
    "team_collaboration": (
        "team", "teams", "colleagues", "collaboration", "collaborative", "teammates",
        "communication", "people", "coworkers",
    ),
    "recognition": (
        "recognition", "recognised", "recognized", "appreciated", "appreciate",
        "appreciation", "valued", "credit", "feedback", "praise",
    ),
    "leadership_vision": (
        "leadership", "vision", "strategy", "direction", "mission", "goals", "executives",
    ),
    "work_mode": ("remote", "office", "hybrid", "commute", "onsite", "home", "wfh"),
    "culture": ("culture", "values", "environment", "atmosphere", "toxic", "trust"),
}
# fmt: on

COMMENT_SCHEMA = T.StructType(
    [
        T.StructField("survey_id", T.StringType()),
        T.StructField("emp_id", T.StringType()),
        T.StructField("comment_source", T.StringType()),
        T.StructField("question_id", T.StringType()),
        T.StructField("dimension", T.StringType()),
        T.StructField("survey_wave", T.IntegerType()),
        T.StructField("submitted_date", T.DateType()),
        T.StructField("comment_text", T.StringType()),
    ]
)
OUTPUT_COLUMNS: tuple[str, ...] = (
    "survey_id",
    "emp_id",
    "comment_source",
    "question_id",
    "dimension",
    "survey_wave",
    "submitted_date",
    "department",
    "seniority_level",
    "work_mode",
    "comment_text",
    "word_count",
    "sentiment_score",
    "sentiment_label",
    "positive_terms",
    "negative_terms",
    "topic",
)


# ---------------------------------------------------------------------------
# Pure transformations (no Delta; unit-tested directly)
# ---------------------------------------------------------------------------
def collect_comments(answers: DataFrame, responses: DataFrame) -> DataFrame:
    """Union of written answers and overall comments of valid responses (COMMENT_SCHEMA)."""
    valid_ids = responses.select("survey_id").distinct()
    answer_comments = (
        answers.join(valid_ids, on="survey_id", how="inner")
        .filter(F.col("written_answer").isNotNull() & (F.trim("written_answer") != ""))
        .select(
            "survey_id",
            "emp_id",
            F.lit("answer").alias("comment_source"),
            "question_id",
            "dimension",
            F.col("survey_wave").cast("int").alias("survey_wave"),
            F.col("submitted_date").cast("date").alias("submitted_date"),
            F.trim("written_answer").alias("comment_text"),
        )
    )
    overall_comments = responses.filter(
        F.col("overall_comment").isNotNull() & (F.trim("overall_comment") != "")
    ).select(
        "survey_id",
        "emp_id",
        F.lit("overall").alias("comment_source"),
        F.lit(None).cast("string").alias("question_id"),
        F.lit("overall").alias("dimension"),
        F.col("survey_wave").cast("int").alias("survey_wave"),
        F.col("submitted_date").cast("date").alias("submitted_date"),
        F.trim("overall_comment").alias("comment_text"),
    )
    return answer_comments.unionByName(overall_comments)


def _tokens(text: Column) -> Column:
    cleaned = F.regexp_replace(F.lower(text), r"[^a-z']+", " ")
    return F.filter(F.split(F.trim(cleaned), " "), lambda t: t != "")


def score_comments(spark: SparkSession, comments: DataFrame) -> DataFrame:
    """Add word_count, sentiment_score, sentiment_label, positive/negative terms and topic."""
    # Deterministic comment key (a generated id could differ between the two uses of `keyed`).
    cid = F.sha2(
        F.concat_ws(
            "||",
            F.coalesce("survey_id", F.lit("<null>")),
            "comment_source",
            F.coalesce("question_id", F.lit("<null>")),
            "comment_text",
        ),
        256,
    )
    keyed = comments.withColumn("_cid", cid).withColumn("_tokens", _tokens(F.col("comment_text")))
    tokens = keyed.select("_cid", F.posexplode("_tokens").alias("pos", "token"))

    lexicon = spark.createDataFrame(
        [(w, float(v)) for w, v in LEXICON.items()], "token string, weight double"
    )
    negators = spark.createDataFrame([(n,) for n in sorted(NEGATIONS)], "neg string")
    by_pos = Window.partitionBy("_cid").orderBy("pos")
    with_context = (
        tokens.withColumn("_prev1", F.lag("token", 1).over(by_pos))
        .withColumn("_prev2", F.lag("token", 2).over(by_pos))
        .join(F.broadcast(lexicon), on="token", how="inner")
        .join(
            F.broadcast(negators.withColumnRenamed("neg", "_n1")),
            F.col("_prev1") == F.col("_n1"),
            "left",
        )
        .join(
            F.broadcast(negators.withColumnRenamed("neg", "_n2")),
            F.col("_prev2") == F.col("_n2"),
            "left",
        )
        .withColumn(
            "_signed",
            F.when(F.col("_n1").isNotNull() | F.col("_n2").isNotNull(), -F.col("weight")).otherwise(
                F.col("weight")
            ),
        )
    )
    sentiment = with_context.groupBy("_cid").agg(
        F.sum("_signed").alias("_raw"),
        F.array_sort(F.collect_set(F.when(F.col("_signed") > 0, F.col("token")))).alias(
            "positive_terms"
        ),
        F.array_sort(F.collect_set(F.when(F.col("_signed") < 0, F.col("token")))).alias(
            "negative_terms"
        ),
    )

    topic_rows = [(kw, topic) for topic, kws in TOPIC_KEYWORDS.items() for kw in kws]
    topic_map = spark.createDataFrame(topic_rows, "token string, topic string")
    topic_hits = (
        tokens.join(F.broadcast(topic_map), on="token", how="inner")
        .groupBy("_cid", "topic")
        .agg(F.count("*").alias("_hits"))
    )
    best = Window.partitionBy("_cid").orderBy(F.col("_hits").desc(), F.col("topic").asc())
    topics = (
        topic_hits.withColumn("_rn", F.row_number().over(best))
        .filter(F.col("_rn") == 1)
        .select("_cid", F.col("topic").alias("_kw_topic"))
    )

    raw = F.coalesce(F.col("_raw"), F.lit(0.0))
    score = F.round(raw / F.sqrt(raw * raw + F.lit(NORMALISATION_ALPHA)), 4)
    empty_terms = F.array().cast("array<string>")
    return (
        keyed.join(sentiment, on="_cid", how="left")
        .join(topics, on="_cid", how="left")
        .withColumn("word_count", F.size("_tokens"))
        .withColumn("sentiment_score", score)
        .withColumn(
            "sentiment_label",
            F.when(F.col("sentiment_score") >= POSITIVE_THRESHOLD, "positive")
            .when(F.col("sentiment_score") <= -POSITIVE_THRESHOLD, "negative")
            .otherwise("neutral"),
        )
        .withColumn("positive_terms", F.coalesce("positive_terms", empty_terms))
        .withColumn("negative_terms", F.coalesce("negative_terms", empty_terms))
        .withColumn(
            "topic",
            F.coalesce(
                F.col("_kw_topic"),
                F.when(F.col("comment_source") == "overall", F.lit("general")).otherwise(
                    F.col("dimension")
                ),
                F.lit("general"),
            ),
        )
        .drop("_cid", "_tokens", "_raw", "_kw_topic")
    )


def attach_employee_attributes(scored: DataFrame, employees_scd2: DataFrame) -> DataFrame:
    """Department / seniority / work mode valid on `submitted_date` (closed SCD2 intervals)."""
    emp = employees_scd2.select(
        F.col("emp_id").alias("_emp_id"),
        "valid_from",
        "valid_to",
        "department",
        "seniority_level",
        "work_mode",
    )
    joined = scored.join(
        emp,
        (scored["emp_id"] == emp["_emp_id"])
        & scored["submitted_date"].between(emp["valid_from"], emp["valid_to"]),
        "left",
    )
    return joined.select(*OUTPUT_COLUMNS)


# ---------------------------------------------------------------------------
# Job
# ---------------------------------------------------------------------------
# Minimal input schemas, used when a Silver table does not exist yet (e.g. a fresh lakehouse
# before the first pulse wave): the job then builds an empty mart instead of failing, so the
# daily DAG and the Gold gate also work on days without any survey data.
EMPTY_INPUT_SCHEMAS: dict[str, T.StructType] = {
    "silver_survey_answers": T.StructType(
        [
            T.StructField("survey_id", T.StringType()),
            T.StructField("emp_id", T.StringType()),
            T.StructField("question_id", T.StringType()),
            T.StructField("dimension", T.StringType()),
            T.StructField("survey_wave", T.IntegerType()),
            T.StructField("submitted_date", T.DateType()),
            T.StructField("written_answer", T.StringType()),
            T.StructField("_batch_date", T.DateType()),
        ]
    ),
    "silver_survey_responses": T.StructType(
        [
            T.StructField("survey_id", T.StringType()),
            T.StructField("emp_id", T.StringType()),
            T.StructField("survey_wave", T.IntegerType()),
            T.StructField("submitted_date", T.DateType()),
            T.StructField("overall_comment", T.StringType()),
            T.StructField("_batch_date", T.DateType()),
        ]
    ),
    "silver_employees_scd2": T.StructType(
        [
            T.StructField("emp_id", T.StringType()),
            T.StructField("valid_from", T.DateType()),
            T.StructField("valid_to", T.DateType()),
            T.StructField("department", T.StringType()),
            T.StructField("seniority_level", T.StringType()),
            T.StructField("work_mode", T.StringType()),
        ]
    ),
}


def _read_silver(spark: SparkSession, root: str, table: str, batch_date: str) -> DataFrame:
    path = join_path(root, "silver", table)
    if not DeltaTable.isDeltaTable(spark, path):
        return spark.createDataFrame([], EMPTY_INPUT_SCHEMAS[table])
    df = spark.read.format("delta").load(path)
    if "_batch_date" in df.columns and table != "silver_employees_scd2":
        df = df.filter(F.col("_batch_date") <= F.to_date(F.lit(batch_date)))
    return df


def run(
    spark: SparkSession,
    batch_date: str,
    lakehouse_root: str | None = None,
    run_id: str | None = None,
) -> dict[str, int]:
    """Rebuild `gold/gold_survey_comment_sentiment` as of `batch_date` + Gold DQ."""
    root = get_lakehouse_root(lakehouse_root)
    run_id = run_id or f"manual-{batch_date}-{uuid.uuid4().hex[:8]}"

    answers = _read_silver(spark, root, "silver_survey_answers", batch_date)
    responses = _read_silver(spark, root, "silver_survey_responses", batch_date)
    employees = _read_silver(spark, root, "silver_employees_scd2", batch_date)

    comments = collect_comments(answers, responses).cache()
    source_count = comments.count()
    mart = attach_employee_attributes(score_comments(spark, comments), employees).withColumn(
        "_gold_updated_at", F.current_timestamp()
    )
    target = join_path(root, "gold", TABLE_NAME)
    mart.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(target)

    stored = spark.read.format("delta").load(target).cache()
    stored_count = stored.count()
    ctx = {"run_id": run_id, "batch_date": batch_date, "layer": "gold", "table_name": TABLE_NAME}
    results = [
        check_not_null(stored, "survey_id", **ctx),
        check_unique_key(stored, ["survey_id", "comment_source", "question_id"], **ctx),
        check_value_range(stored, "sentiment_score", min_value=-1.0, max_value=1.0, **ctx),
        check_accepted_values(stored, "sentiment_label", SENTIMENT_LABELS, allow_null=False, **ctx),
        check_reconciliation(source_count, stored_count, 0, **ctx),
        check_row_condition(
            stored,
            "department IS NULL",
            check_name="comment_without_department",
            **ctx,
        ),
    ]
    write_audit_results(spark, results, join_path(root, "dq", "dq_audit_results"))

    labels = {
        r["sentiment_label"]: r["count"]
        for r in stored.groupBy("sentiment_label").count().collect()
    }
    counts = {
        "comments": stored_count,
        "positive": int(labels.get("positive", 0)),
        "neutral": int(labels.get("neutral", 0)),
        "negative": int(labels.get("negative", 0)),
    }
    comments.unpersist()
    stored.unpersist()
    enforce_dq_gate(results)
    return counts


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Build gold_survey_comment_sentiment (NLP bonus).")
    parser.add_argument("--batch-date", required=True, help="Logical batch date (YYYY-MM-DD).")
    parser.add_argument("--lakehouse-root", default=None, help="Override Lakehouse root path.")
    parser.add_argument("--run-id", default=None, help="Orchestrator run identifier.")
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    spark = get_spark_session("gold-survey-comment-sentiment")
    try:
        counts = run(spark, args.batch_date, args.lakehouse_root, args.run_id)
        summary = ", ".join(f"{k}={v}" for k, v in counts.items())
        print(f"[gold] {TABLE_NAME} batch_date={args.batch_date}: {summary}")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
