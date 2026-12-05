"""Unit tests for the comment-insights metrics (`reporting/comment_metrics.py`).

Pure pandas; skipped in the Spark container (it does not mount `reporting/`), run in CI and
locally with `uv run pytest tests/test_reporting_comment_insights.py`.
"""

from __future__ import annotations

import pytest

pd = pytest.importorskip("pandas")
cm = pytest.importorskip("reporting.comment_metrics")


@pytest.fixture()
def comments():
    rows = [
        ("S1", 1, "Data", "workload", "negative", -0.6, "Too much overtime"),
        ("S1", 1, "Data", "management", "positive", 0.7, "Great manager"),
        ("S2", 1, None, "compensation", "negative", -0.4, "Salary is not good"),
        ("S3", 2, "Sales", "team", "positive", 0.5, "Good team"),
        ("S3", 2, "Sales", "general", "neutral", 0.0, "Meetings on Tuesday"),
    ]
    raw = pd.DataFrame(
        rows,
        columns=[
            "survey_id", "survey_wave", "department", "topic", "sentiment_label",
            "sentiment_score", "comment_text",
        ],
    )  # fmt: skip
    return cm.prepare(raw)


def test_prepare_missing_mart():
    empty = cm.prepare(None)
    assert empty.empty
    assert cm.kpis(empty)["positive_pct"] is None
    assert cm.by_group(empty, "topic").empty


def test_kpis_and_unknown_department(comments):
    k = cm.kpis(comments)
    assert (k["comments"], k["respondents"]) == (5, 3)
    assert (k["positive_pct"], k["negative_pct"]) == (40.0, 40.0)
    assert k["avg_score"] == pytest.approx(0.04)
    assert "Unknown" in set(comments["department"])


def test_filters(comments):
    assert len(cm.filter_comments(comments, waves=[2])) == 2
    assert len(cm.filter_comments(comments, labels=["negative"], departments=["Data"])) == 1
    assert len(cm.filter_comments(comments, search="MANAGER")) == 1
    assert len(cm.filter_comments(comments, topics=["team", "general"])) == 2


def test_by_group_net_sentiment(comments):
    dep = cm.by_group(comments, "department").set_index("department")
    assert dep.loc["Data", "comments"] == 2
    assert dep.loc["Data", "net_sentiment_pct"] == 0.0
    assert dep.loc["Sales", "net_sentiment_pct"] == 50.0
    assert dep.loc["Unknown", "net_sentiment_pct"] == -100.0
    assert list(dep.index)[0] == "Unknown"  # worst first
