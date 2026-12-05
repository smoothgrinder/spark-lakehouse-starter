"""Employee comment insights (NLP bonus) — section of View 2 "HR, Attrition & eNPS Pulse".

Reads only `gold/gold_survey_comment_sentiment`. Role A's `reporting/views/hr.py` can call
`render()` at the end of the HR view; until then `reporting/app.py` shows it in the HR tab.
"""

from __future__ import annotations

import pandas as pd
import plotly.express as px
import streamlit as st

from reporting import comment_metrics as cm
from reporting.db import read_delta_table

MART = "gold/gold_survey_comment_sentiment"
LABEL_COLORS = {"positive": "#2e7d32", "neutral": "#9e9e9e", "negative": "#c62828"}
DEFINITIONS: list[tuple[str, str]] = [
    (
        "Comment",
        "A non-blank written answer (Q01–Q10) or overall comment of a valid survey response.",
    ),
    (
        "Sentiment score",
        "Lexicon-based score in (-1, 1): sum of word weights (negation flips a word, e.g. "
        "'not good'), normalised as s / sqrt(s² + 15).",
    ),
    ("Label", "positive if score ≥ 0.05, negative if ≤ −0.05, otherwise neutral."),
    (
        "Topic",
        "Keyword topic with the most hits (work_life_balance, compensation, manager_support, ...); "
        "without hits the question's dimension, 'general' for overall comments.",
    ),
    ("Net sentiment", "% positive − % negative comments of the group."),
    ("Department", "The employee's department valid on the submission date (SCD2)."),
]


@st.cache_data(ttl=60, show_spinner="Loading comment sentiment ...")
def load() -> pd.DataFrame:
    return cm.prepare(read_delta_table(MART))


def render() -> None:
    st.markdown("### Employee comments — sentiment & topics (NLP)")
    st.caption(f"Source: `{MART}` (Gold).")
    with st.expander("How the comment KPIs are defined"):
        st.dataframe(
            pd.DataFrame(DEFINITIONS, columns=["KPI", "Definition"]),
            use_container_width=True,
            hide_index=True,
        )
    df = load()
    if df.empty:
        st.info("`gold_survey_comment_sentiment` is not built yet (run the Gold NLP job).")
        return

    c1, c2, c3, c4, c5 = st.columns(5)
    waves = sorted(int(w) for w in df["survey_wave"].dropna().unique())
    sel_waves = c1.multiselect("Wave", waves, default=waves, key="ci_wave")
    deps = sorted(df["department"].unique())
    sel_deps = c2.multiselect("Department", deps, default=[], placeholder="All", key="ci_dep")
    topics = sorted(df["topic"].unique())
    sel_topics = c3.multiselect("Topic", topics, default=[], placeholder="All", key="ci_topic")
    sel_labels = c4.multiselect("Sentiment", list(cm.LABELS), default=[], placeholder="All",
                                key="ci_label")  # fmt: skip
    search = c5.text_input("Search text", key="ci_search")
    view = cm.filter_comments(
        df,
        waves=sel_waves,
        departments=sel_deps or None,
        topics=sel_topics or None,
        labels=sel_labels or None,
        search=search,
    )

    k = cm.kpis(view)
    t = st.columns(5)
    t[0].metric("Comments", f"{k['comments']:,}")
    t[1].metric("Respondents", f"{k['respondents']:,}")
    t[2].metric("Positive", "–" if k["positive_pct"] is None else f"{k['positive_pct']} %")
    t[3].metric("Negative", "–" if k["negative_pct"] is None else f"{k['negative_pct']} %")
    t[4].metric("Avg score", "–" if k["avg_score"] is None else f"{k['avg_score']:+.3f}")
    if view.empty:
        st.warning("No comments match the filters.")
        return

    left, right = st.columns(2)
    topic_long = cm.by_group(view, "topic").melt(
        id_vars="topic", value_vars=list(cm.LABELS), var_name="label", value_name="n_comments"
    )
    topic_fig = px.bar(
        topic_long, x="n_comments", y="topic", color="label", orientation="h",
        color_discrete_map=LABEL_COLORS, title="Sentiment by topic",
        labels={"n_comments": "Comments", "topic": ""},
    )  # fmt: skip
    topic_fig.update_yaxes(categoryorder="total ascending")  # most discussed topic on top
    left.plotly_chart(topic_fig, use_container_width=True)
    dep = cm.by_group(view, "department")
    right.plotly_chart(
        px.bar(
            dep, x="net_sentiment_pct", y="department", orientation="h",
            title="Net sentiment by department (% positive − % negative)",
            labels={"net_sentiment_pct": "Net sentiment %", "department": ""},
        ),
        use_container_width=True,
    )  # fmt: skip

    st.markdown("#### Comments")
    st.dataframe(
        view.sort_values("sentiment_score")[
            ["survey_wave", "department", "topic", "sentiment_label", "sentiment_score",
             "comment_source", "question_id", "comment_text"]
        ],
        use_container_width=True,
        hide_index=True,
    )  # fmt: skip
