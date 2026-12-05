"""Pure pandas metrics for the employee-comment insights (NLP bonus) in the HR view.

Source: `gold/gold_survey_comment_sentiment` (one row per written comment, with
`sentiment_score` in (-1, 1), `sentiment_label`, `topic`, wave and point-in-time department).
"""

from __future__ import annotations

from collections.abc import Iterable

import pandas as pd

LABELS: tuple[str, ...] = ("positive", "neutral", "negative")


def prepare(raw: pd.DataFrame | None) -> pd.DataFrame:
    """Normalise types; empty frame (with the needed columns) when the mart does not exist."""
    columns = [
        "survey_id",
        "emp_id",
        "comment_source",
        "question_id",
        "dimension",
        "survey_wave",
        "department",
        "seniority_level",
        "work_mode",
        "comment_text",
        "sentiment_score",
        "sentiment_label",
        "topic",
    ]
    if raw is None or raw.empty:
        return pd.DataFrame({c: pd.Series(dtype="object") for c in columns})
    df = raw.copy()
    df["department"] = df["department"].fillna("Unknown")
    df["sentiment_score"] = pd.to_numeric(df["sentiment_score"]).astype("float64")
    df["survey_wave"] = pd.to_numeric(df["survey_wave"]).astype("Int64")
    return df


def filter_comments(
    df: pd.DataFrame,
    *,
    waves: Iterable[int] | None = None,
    departments: Iterable[str] | None = None,
    topics: Iterable[str] | None = None,
    labels: Iterable[str] | None = None,
    search: str = "",
) -> pd.DataFrame:
    """Filter by wave, department, topic, label and a case-insensitive text search."""
    mask = pd.Series(True, index=df.index)
    if waves is not None:
        mask &= df["survey_wave"].isin(list(waves))
    if departments is not None:
        mask &= df["department"].isin(list(departments))
    if topics is not None:
        mask &= df["topic"].isin(list(topics))
    if labels is not None:
        mask &= df["sentiment_label"].isin(list(labels))
    if search.strip():
        mask &= df["comment_text"].str.contains(search.strip(), case=False, regex=False)
    return df[mask]


def kpis(df: pd.DataFrame) -> dict[str, object]:
    """Comment count, share of positive/negative comments, average score, respondents."""
    n = int(len(df))
    counts = df["sentiment_label"].value_counts()

    def share(label: str) -> float | None:
        return round(100.0 * int(counts.get(label, 0)) / n, 1) if n else None

    return {
        "comments": n,
        "respondents": int(df["survey_id"].nunique()),
        "positive_pct": share("positive"),
        "negative_pct": share("negative"),
        "avg_score": round(float(df["sentiment_score"].mean()), 3) if n else None,
    }


def by_group(df: pd.DataFrame, group: str) -> pd.DataFrame:
    """Per group: comments, label counts, average score and net sentiment (% pos − % neg)."""
    columns = [group, "comments", *LABELS, "avg_score", "net_sentiment_pct"]
    if df.empty:
        return pd.DataFrame(columns=columns)
    labels = (
        df.groupby([group, "sentiment_label"]).size().unstack(fill_value=0)
        .reindex(columns=list(LABELS), fill_value=0)
    )  # fmt: skip
    out = labels.join(df.groupby(group)["sentiment_score"].mean().rename("avg_score"))
    out["comments"] = out[list(LABELS)].sum(axis=1)
    out["avg_score"] = out["avg_score"].round(3)
    net = 100.0 * (out["positive"] - out["negative"]) / out["comments"]
    out["net_sentiment_pct"] = net.round(1)
    return out.reset_index().sort_values("net_sentiment_pct")[columns].reset_index(drop=True)
