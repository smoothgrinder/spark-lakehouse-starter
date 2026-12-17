"""Unit tests for the churn dashboard tab (skipped where the reporting stack is missing)."""

from __future__ import annotations

import pytest

pd = pytest.importorskip("pandas")
pytest.importorskip("plotly")
pytest.importorskip("streamlit")
pytest.importorskip("reporting")

from reporting.views import churn  # noqa: E402


@pytest.fixture()
def metrics() -> pd.DataFrame:
    rows = [
        ("data", None, "employees", 1200.0, None),
        ("performance", "random_forest", "cv_roc_auc", 0.7, 0.1),
        ("performance", "logistic_regression", "cv_roc_auc", 0.8, 0.1),
        ("importance", "logistic_regression", "q05", 0.01, 0.0),
        ("importance", "logistic_regression", "compa_ratio", 0.05, 0.0),
        ("importance", "logistic_regression", "new_column", 0.02, 0.0),
    ]
    return pd.DataFrame(rows, columns=["section", "model", "name", "value", "std"])


def test_performance_table_puts_the_primary_model_first(metrics):
    table = churn.performance_table(metrics)
    assert list(table.index) == ["logistic_regression", "random_forest"]
    assert table.loc["random_forest", "cv_roc_auc"] == 0.7


def test_top_importances_are_sorted_and_labelled(metrics):
    top = churn.top_importances(metrics, n=2)
    assert top["label"].tolist() == ["Pay compared with peers", "new_column"]


def test_churn_by_group_uses_lower_edge_and_skips_missing():
    features = pd.DataFrame(
        {
            "compa_ratio": [0.89, 0.9, 1.1, None],
            "churned_within_quarter": [1, 0, 1, 1],
        }
    )
    out = churn.churn_by_group(features, "Pay compared with peers")
    assert out["employees"].tolist() == [1, 1, 1]
    assert out["churn_rate"].tolist() == [100.0, 0.0, 100.0]
