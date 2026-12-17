"""Unit tests for the churn model (`gold/churn_model_metrics`)."""

from __future__ import annotations

from pathlib import Path

import pytest
from pyspark.sql import SparkSession

np = pytest.importorskip("numpy")
pd = pytest.importorskip("pandas")
pytest.importorskip("sklearn")

from spark_jobs.gold import train_churn_model as tcm  # noqa: E402


def _table(n: int = 300, leavers: int = 30) -> pd.DataFrame:
    """Synthetic employees: leavers are paid below their peers, everything else is noise."""
    rng = np.random.default_rng(0)
    table = pd.DataFrame({c: rng.normal(size=n) for c in tcm.NUMERIC})
    for column in tcm.CATEGORICAL:
        table[column] = rng.choice(["a", "b"], size=n)
    table["emp_id"] = [f"E{i:03d}" for i in range(n)]
    table["has_survey_response"] = rng.random(n) > 0.2
    table.loc[~table["has_survey_response"], "q05"] = None
    table[tcm.LABEL] = (np.arange(n) < leavers).astype(int)
    table["compa_ratio"] = 1.0 - 0.3 * table[tcm.LABEL] + rng.normal(scale=0.1, size=n)
    return table


def test_label_and_identifiers_are_not_features():
    forbidden = {"emp_id", "manager_id", "snapshot_date", "label_complete", tcm.LABEL}
    assert not forbidden & set(tcm.FEATURES)


def test_evaluate_finds_the_signal():
    rows = {(s, m, n): v for s, m, n, v, _ in tcm.evaluate(*tcm.prepare(_table()))}
    assert rows[("data", None, "leavers")] == 30
    for model in tcm.make_models():
        assert rows[("performance", model, "cv_roc_auc")] > 0.9
    importance = {n: v for (s, _, n), v in rows.items() if s == "importance"}
    assert set(importance) == set(tcm.FEATURES)
    assert max(importance, key=importance.get) == "compa_ratio"


def test_row_order_does_not_change_the_folds():
    table = _table()
    features, y = tcm.prepare(table)
    shuffled, shuffled_y = tcm.prepare(table.sample(frac=1, random_state=1))
    pd.testing.assert_frame_equal(features, shuffled)
    assert (y == shuffled_y).all()


def test_top_share_recall():
    y = np.array([1, 0, 0, 0, 1, 0, 0, 0, 0, 0])
    risk = np.array([0.9, 0.8, 0.1, 0.1, 0.2, 0, 0, 0, 0, 0])
    assert tcm.top_share_recall(y, risk) == 0.5  # top 2 of 10 contain 1 of the 2 leavers


def test_run_writes_metrics_only_for_a_complete_label(spark: SparkSession, tmp_path: Path):
    lake = str(tmp_path)
    assert tcm.run(spark, "2026-07-19", lake) is None  # features not built yet

    table = _table(n=100, leavers=20).astype({c: "float64" for c in tcm.NUMERIC})
    frame = spark.createDataFrame([tuple(r) for r in table.to_numpy()], list(table.columns))
    path = f"{lake}/gold/{tcm.FEATURES_TABLE}"
    for complete in (False, True):
        (
            frame.selectExpr("*", f"{str(complete).lower()} as label_complete")
            .write.format("delta")
            .mode("overwrite")
            .save(path)
        )
        out = tcm.run(spark, "2026-07-19", lake, run_id="r1")
        assert (out is not None) == complete
    assert out.filter("section = 'importance'").count() == len(tcm.FEATURES)
    assert {r["_run_id"] for r in out.collect()} == {"r1"}
