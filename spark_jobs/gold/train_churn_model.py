"""Churn model (bonus): `gold/gold_employee_churn_features` -> `gold/churn_model_metrics`.

Trains two scikit-learn classifiers that predict `churned_within_quarter` and stores how well they
do and which features matter. Run it once the 90-day label window is closed; it is not part of the
daily DAG. Runs with an incomplete label, or with too few leavers to evaluate, write nothing.

- Models: logistic regression (`PRIMARY_MODEL`: simplest, easiest to explain) and a random forest as
  a comparison. Settings are fixed in the code, not tuned on the results.
- Features: the point-in-time columns of the feature table. Left out on purpose: the label columns,
  `snapshot_date`, and the identifiers `emp_id` and `manager_id` (167 managers for 1,200 employees,
  so a model would memorize teams).
- Missing values (mostly employees without a survey response) are filled with the median. Filling,
  scaling and encoding are fitted inside each training fold only, so test rows never influence them.
- Evaluation: only 40 of 1,200 employees leave in the window, so a single 25 % test split holds 10
  leavers and its ROC-AUC depends mostly on the random seed (0.62 to 0.87 over 12 seeds). The
  headline is therefore `cv_roc_auc`: 5-fold stratified cross-validation, repeated 5 times. The
  single stratified split is stored next to it as `split_roc_auc`.
- Importance: permutation importance of the primary model on the held-out folds, i.e. how much the
  ROC-AUC drops when one original column is shuffled. Correlated columns share their importance.

Output, one row per number: `section, model, name, value, std`.
- `data`: `employees`, `leavers`.
- `performance`: `cv_roc_auc`, `cv_average_precision`, `cv_top20_recall` (share of the leavers found
  among the 20 % with the highest predicted risk), `split_roc_auc`. `std` is the spread over folds.
- `importance`: one row per feature.
No per-employee predictions are stored. Seeds are fixed, so a re-run gives the same numbers.
"""

from __future__ import annotations

import argparse
import math
import uuid

import numpy as np
import pandas as pd
from delta.tables import DeltaTable
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from sklearn.compose import ColumnTransformer
from sklearn.ensemble import RandomForestClassifier
from sklearn.impute import SimpleImputer
from sklearn.inspection import permutation_importance
from sklearn.linear_model import LogisticRegression
from sklearn.metrics import average_precision_score, roc_auc_score
from sklearn.model_selection import RepeatedStratifiedKFold, train_test_split
from sklearn.pipeline import Pipeline, make_pipeline
from sklearn.preprocessing import OneHotEncoder, StandardScaler

from spark_jobs.common.spark_session import get_lakehouse_root, get_spark_session, join_path

FEATURES_TABLE = "gold_employee_churn_features"
TABLE_NAME = "churn_model_metrics"
LABEL = "churned_within_quarter"
CATEGORICAL = ("department", "seniority_level", "work_mode")
NUMERIC = (
    "distance_km",
    "hourly_rate_eur",
    "compa_ratio",
    "tenure_years",
    "months_since_promotion",
    "avg_daily_hours",
    "weekend_work_days",
    "has_survey_response",
    "enps_score",
    *(f"q{i:02d}" for i in range(2, 11)),
)
FEATURES = (*CATEGORICAL, *NUMERIC)
PRIMARY_MODEL = "logistic_regression"
SEED = 42
FOLDS = 5
REPEATS = 5
TEST_SIZE = 0.25
TOP_SHARE = 0.20
OUTPUT_SCHEMA = "section string, model string, name string, value double, std double"


def make_models() -> dict[str, Pipeline]:
    """Fresh, unfitted pipelines. Class weights offset the few leavers."""

    def preprocess() -> ColumnTransformer:
        return ColumnTransformer(
            [
                ("categorical", OneHotEncoder(handle_unknown="ignore"), list(CATEGORICAL)),
                (
                    "numeric",
                    make_pipeline(
                        SimpleImputer(strategy="median", keep_empty_features=True),
                        StandardScaler(),
                    ),
                    list(NUMERIC),
                ),
            ]
        )

    return {
        PRIMARY_MODEL: make_pipeline(
            preprocess(), LogisticRegression(C=0.1, class_weight="balanced", max_iter=2000)
        ),
        "random_forest": make_pipeline(
            preprocess(),
            RandomForestClassifier(
                n_estimators=300,
                min_samples_leaf=10,
                class_weight="balanced_subsample",
                random_state=SEED,
            ),
        ),
    }


def prepare(table: pd.DataFrame) -> tuple[pd.DataFrame, np.ndarray]:
    """Model inputs and label, in a fixed row order so that the folds are reproducible."""
    ordered = table.sort_values("emp_id").reset_index(drop=True)
    features = ordered[list(FEATURES)].astype(dict.fromkeys(NUMERIC, "float64"))
    return features, ordered[LABEL].to_numpy(dtype=int)


def top_share_recall(y: np.ndarray, risk: np.ndarray, share: float = TOP_SHARE) -> float:
    """Share of all leavers found among the `share` of employees with the highest risk."""
    flagged = np.argsort(-risk, kind="stable")[: math.ceil(len(y) * share)]
    return float(y[flagged].sum() / y.sum())


def evaluate(features: pd.DataFrame, y: np.ndarray) -> list[tuple]:
    """Train and score both models; returns the rows of the metrics table."""
    rows: list[tuple] = [
        ("data", None, "employees", float(len(y)), None),
        ("data", None, "leavers", float(y.sum()), None),
    ]
    folds = list(
        RepeatedStratifiedKFold(n_splits=FOLDS, n_repeats=REPEATS, random_state=SEED).split(
            features, y
        )
    )
    split = train_test_split(np.arange(len(y)), test_size=TEST_SIZE, stratify=y, random_state=SEED)

    def fit_predict(model: Pipeline, train: np.ndarray, test: np.ndarray) -> np.ndarray:
        model.fit(features.iloc[train], y[train])
        return model.predict_proba(features.iloc[test])[:, 1]

    importances = []
    for name, model in make_models().items():
        scores: dict[str, list[float]] = {
            "cv_roc_auc": [],
            "cv_average_precision": [],
            "cv_top20_recall": [],
        }
        for train, test in folds:
            risk = fit_predict(model, train, test)
            scores["cv_roc_auc"].append(roc_auc_score(y[test], risk))
            scores["cv_average_precision"].append(average_precision_score(y[test], risk))
            scores["cv_top20_recall"].append(top_share_recall(y[test], risk))
            if name == PRIMARY_MODEL:
                importances.append(
                    permutation_importance(
                        model,
                        features.iloc[test],
                        y[test],
                        scoring="roc_auc",
                        n_repeats=5,
                        random_state=SEED,
                    ).importances_mean
                )
        for metric, values in scores.items():
            rows.append(
                ("performance", name, metric, float(np.mean(values)), float(np.std(values)))
            )
        split_auc = roc_auc_score(y[split[1]], fit_predict(model, *split))
        rows.append(("performance", name, "split_roc_auc", float(split_auc), None))

    for feature, mean, std in zip(
        FEATURES, np.mean(importances, axis=0), np.std(importances, axis=0), strict=True
    ):
        rows.append(("importance", PRIMARY_MODEL, feature, float(mean), float(std)))
    return rows


def run(
    spark: SparkSession,
    batch_date: str,
    lakehouse_root: str | None = None,
    run_id: str | None = None,
) -> DataFrame | None:
    """Rebuild `gold/churn_model_metrics`; None (nothing written) while it cannot be evaluated."""
    lakehouse = get_lakehouse_root(lakehouse_root)
    run_id = run_id or f"manual_{uuid.uuid4().hex[:8]}"
    source = join_path(lakehouse, "gold", FEATURES_TABLE)
    if not DeltaTable.isDeltaTable(spark, source):
        print(f"[{TABLE_NAME}] {FEATURES_TABLE} is not built yet; skipping")
        return None
    labelled = spark.read.format("delta").load(source).filter(F.col("label_complete"))
    table = pd.DataFrame(
        [r.asDict() for r in labelled.select("emp_id", *FEATURES, LABEL).collect()],
        columns=["emp_id", *FEATURES, LABEL],
    )
    leavers = int(table[LABEL].sum())
    if min(leavers, len(table) - leavers) < FOLDS:
        print(f"[{TABLE_NAME}] {leavers} leavers with a complete label; skipping")
        return None

    target = join_path(lakehouse, "gold", TABLE_NAME)
    (
        spark.createDataFrame(evaluate(*prepare(table)), OUTPUT_SCHEMA)
        .select(
            "*",
            F.to_date(F.lit(batch_date)).alias("_as_of_date"),
            F.lit(run_id).alias("_run_id"),
            F.current_timestamp().alias("_gold_updated_at"),
        )
        .coalesce(1)
        .write.format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .save(target)
    )
    return spark.read.format("delta").load(target)


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Train and evaluate the churn model.")
    parser.add_argument("--batch-date", required=True, help="Logical batch date (YYYY-MM-DD).")
    parser.add_argument("--lakehouse-root", default=None, help="Override Lakehouse root path.")
    parser.add_argument("--run-id", default=None, help="Orchestrator run identifier.")
    return parser.parse_args()


if __name__ == "__main__":
    args = parse_args()
    spark = get_spark_session("gold-train-churn-model")
    try:
        metrics = run(spark, args.batch_date, args.lakehouse_root, args.run_id)
        if metrics is not None:
            metrics.filter("section <> 'importance'").show(truncate=False)
    finally:
        spark.stop()
