"""HR, Attrition & eNPS tab.

Reads only Gold: `gold_hr_enps_analytics` (eNPS, drivers, attrition), `gold_survey_comments`
(written answers, no employee ids) and `gold_employee_churn_features` (`compa_ratio` buckets).

Scores and rates are always recomputed from the summed counts of the selected groups. Averaging
the per-group `enps_score` or attrition rates would give tiny groups the same weight as big ones.
"""

from __future__ import annotations

import pandas as pd
import plotly.graph_objects as go
import streamlit as st

from reporting.db import read_delta_table

BLUE, ORANGE = "#257de0", "#f47230"
DRIVERS = {
    "avg_q02": "Work-life balance",
    "avg_q03": "Compensation fairness",
    "avg_q04": "Manager support",
    "avg_q05": "Career growth",
    "avg_q06": "Role clarity",
    "avg_q07": "Team collaboration",
    "avg_q08": "Tools and processes",
    "avg_q09": "Leadership vision",
    "avg_q10": "Recognition",
}
DIMENSIONS = {
    "Department": "department",
    "Work mode": "work_mode",
    "Seniority": "seniority_level",
}
COUNTS = [
    "respondent_count",
    "promoter_count",
    "passive_count",
    "detractor_count",
    "headcount",
    "voluntary_leavers",
    "involuntary_leavers",
]
COMPA_BINS = [0, 0.9, 1.1, float("inf")]
COMPA_LABELS = ["Below 0.90", "0.90 to 1.10", "Above 1.10"]


def add_rates(counts: pd.DataFrame) -> pd.DataFrame:
    """Add eNPS and attrition rates derived from summed counts (NaN when there is no base)."""
    out = counts.copy()
    respondents = out["respondent_count"].where(out["respondent_count"] > 0)
    headcount = out["headcount"].where(out["headcount"] > 0)
    out["enps"] = (out["promoter_count"] - out["detractor_count"]) / respondents * 100
    out["voluntary_rate"] = out["voluntary_leavers"] / headcount * 100
    out["involuntary_rate"] = out["involuntary_leavers"] / headcount * 100
    return out


def rollup(df: pd.DataFrame, by: str) -> pd.DataFrame:
    """Sum the counts per `by` and recompute the rates."""
    return add_rates(df.groupby(by, as_index=False)[COUNTS].sum())


def driver_averages(df: pd.DataFrame) -> pd.Series:
    """Respondent-weighted average per driver question, lowest first."""
    averages = {}
    for column, label in DRIVERS.items():
        known = df[df[column].notna() & (df["respondent_count"] > 0)]
        weight = known["respondent_count"].sum()
        if weight:
            averages[label] = (known[column] * known["respondent_count"]).sum() / weight
    return pd.Series(averages, dtype=float).sort_values()


def compa_buckets(features: pd.DataFrame) -> pd.DataFrame:
    """Employees and churn rate per `compa_ratio` bucket."""
    bucket = pd.cut(features["compa_ratio"], COMPA_BINS, labels=COMPA_LABELS, right=False)
    grouped = features.groupby(bucket, observed=False)["churned_within_quarter"]
    out = grouped.agg(employees="size", churned="sum").reset_index(names="bucket")
    out["churn_rate"] = out["churned"] / out["employees"].where(out["employees"] > 0) * 100
    return out


def _bars(
    labels: list[str],
    series: list[tuple[str, list[float], str]],
    axis_title: str,
    number_format: str,
    axis_range: list[float] | None = None,
) -> None:
    """Horizontal bars with direct value labels; a legend only for two or more series."""
    figure = go.Figure(
        [
            go.Bar(
                name=name,
                y=labels,
                x=values,
                orientation="h",
                marker={"color": color, "cornerradius": 4},
                texttemplate=f"%{{x:{number_format}}}",
                textposition="outside",
                cliponaxis=False,
                hovertemplate=f"%{{y}}<br>{name}: %{{x:{number_format}}}<extra></extra>",
            )
            for name, values, color in series
        ]
    )
    figure.update_layout(
        height=90 + len(labels) * (30 + 18 * (len(series) - 1)),
        margin={"l": 0, "r": 40, "t": 30 if len(series) > 1 else 10, "b": 0},
        bargap=0.35,
        bargroupgap=0.1,
        showlegend=len(series) > 1,
        legend={"orientation": "h", "y": 1.02, "yanchor": "bottom", "traceorder": "normal"},
    )
    figure.update_xaxes(title=axis_title, range=axis_range, zeroline=True)
    figure.update_yaxes(autorange="reversed", automargin=True)
    st.plotly_chart(figure, key=f"hr_chart_{axis_title}")


def _metric(label: str, value: float, fmt: str, **kwargs: object) -> None:
    st.metric(label, "n/a" if pd.isna(value) else format(value, fmt), **kwargs)


def _filters(df: pd.DataFrame) -> tuple[int, dict[str, list[str]]]:
    waves = sorted(df["survey_wave"].unique(), reverse=True)
    columns = st.columns(4)
    wave = columns[0].selectbox(
        "Survey wave", waves, format_func=lambda w: f"Wave {w}", key="hr_wave"
    )
    chosen = {}
    for column, (label, field) in zip(columns[1:], DIMENSIONS.items(), strict=True):
        chosen[field] = column.multiselect(
            label, sorted(df[field].unique()), placeholder="All", key=f"hr_{field}"
        )
    return int(wave), chosen


def _apply(df: pd.DataFrame, chosen: dict[str, list[str]]) -> pd.DataFrame:
    for field, values in chosen.items():
        if values:
            df = df[df[field].isin(values)]
    return df


def _headline(selected: pd.DataFrame, wave: int) -> None:
    by_wave = rollup(selected, "survey_wave").set_index("survey_wave")
    now = by_wave.loc[wave]
    previous = by_wave["enps"].get(wave - 1)
    columns = st.columns(4)
    with columns[0]:
        delta = None
        if previous is not None and pd.notna(previous) and pd.notna(now["enps"]):
            delta = f"{now['enps'] - previous:+.1f} vs. wave {wave - 1}"
        _metric("eNPS", now["enps"], ".1f", delta=delta, help="% promoters minus % detractors")
    with columns[1]:
        st.metric("Respondents", f"{int(now['respondent_count']):,}")
    with columns[2]:
        _metric("Voluntary attrition (%)", now["voluntary_rate"], ".2f")
    with columns[3]:
        _metric("Involuntary attrition (%)", now["involuntary_rate"], ".2f")
    st.caption(
        f"Attrition: share of the {int(now['headcount']):,} employees active on the first day of "
        "the wave who left before the next wave (or the latest load). Waves cover periods of "
        "different length, so compare groups within a wave, not waves with each other."
    )


def _compa_section(chosen: dict[str, list[str]]) -> None:
    st.markdown("#### Attrition by pay position (compa-ratio)")
    features = read_delta_table("gold/gold_employee_churn_features")
    if features is None:
        st.info("gold_employee_churn_features is not built yet.")
        return
    features = _apply(features, chosen)
    if features.empty:
        st.info("No employees match the filters.")
        return
    buckets = compa_buckets(features)
    labels = [f"{r.bucket} (n={r.employees})" for r in buckets.itertuples()]
    _bars(
        labels,
        [("Churn rate", buckets["churn_rate"].tolist(), BLUE)],
        "Left within 90 days of the feature snapshot (%)",
        ".1f",
    )
    st.caption(
        "Compa-ratio is the hourly rate divided by the median of the same department and "
        "seniority. Voluntary and involuntary departures together; not tied to the wave filter."
    )
    if not features["label_complete"].all():
        st.warning("The 90-day window is not complete yet, so these rates are still too low.")


def _comments_section(wave: int, chosen: dict[str, list[str]]) -> None:
    st.markdown("#### Written comments")
    comments = read_delta_table("gold/gold_survey_comments")
    if comments is None:
        st.info("gold_survey_comments is not built yet.")
        return
    comments = _apply(comments[comments["survey_wave"] == wave], chosen)
    columns = st.columns(3)
    category = columns[0].multiselect(
        "Respondent type",
        ["Promoter", "Passive", "Detractor"],
        placeholder="All",
        key="hr_category",
    )
    topics = sorted(comments["dimension"].dropna().unique())
    topic = columns[1].multiselect("Question topic", topics, placeholder="All", key="hr_topic")
    text = columns[2].text_input("Comment contains", key="hr_text").strip()
    if category:
        comments = comments[comments["enps_category"].isin(category)]
    if topic:
        comments = comments[comments["dimension"].isin(topic)]
    if text:
        comments = comments[
            comments["written_answer"].str.contains(text, case=False, regex=False, na=False)
        ]
    st.caption(f"{len(comments):,} comments")
    shown = {
        "submitted_date": "Date",
        "department": "Department",
        "enps_category": "Respondent type",
        "dimension": "Topic",
        "numeric_score": "Score",
        "written_answer": "Comment",
    }
    table = comments.sort_values(["submitted_date", "survey_id", "question_id"], ascending=False)
    table = table[list(shown)].rename(columns=shown)
    table["Date"] = pd.to_datetime(table["Date"]).dt.date
    st.dataframe(table, hide_index=True)


def render() -> None:
    st.subheader("HR, Attrition & eNPS Pulse")
    df = read_delta_table("gold/gold_hr_enps_analytics")
    if df is None:
        st.info("gold_hr_enps_analytics is not built yet.")
        return
    if df.empty:
        st.info("No survey wave has been loaded yet.")
        return

    wave, chosen = _filters(df)
    selected = _apply(df, chosen)
    current = selected[selected["survey_wave"] == wave]
    if current.empty:
        st.info("No data matches the filters.")
        return
    _headline(selected, wave)

    left, right = st.columns(2)
    with left:
        st.markdown("#### eNPS by department")
        departments = rollup(current, "department").dropna(subset=["enps"]).sort_values("enps")
        labels = [f"{r.department} (n={r.respondent_count})" for r in departments.itertuples()]
        _bars(
            labels,
            [("eNPS", departments["enps"].tolist(), BLUE)],
            "eNPS (-100 to +100)",
            ".1f",
            [-110, 110],
        )
    with right:
        st.markdown("#### Driver scores, weakest first")
        drivers = driver_averages(current)
        _bars(
            drivers.index.tolist(),
            [("Average score", drivers.tolist(), BLUE)],
            "Average answer (scale 1 to 5)",
            ".2f",
            [0, 5.5],
        )

    st.markdown("#### Attrition by group")
    dimension = st.radio("Group by", list(DIMENSIONS), horizontal=True, key="hr_attrition_by")
    field = DIMENSIONS[dimension]
    groups = rollup(current, field)
    groups = groups[groups["headcount"] > 0]
    _bars(
        [f"{value} (n={count})" for value, count in zip(groups[field], groups["headcount"])],
        [
            ("Voluntary", groups["voluntary_rate"].tolist(), BLUE),
            ("Involuntary", groups["involuntary_rate"].tolist(), ORANGE),
        ],
        "Share of headcount that left (%)",
        ".1f",
    )

    _compa_section(chosen)
    _comments_section(wave, chosen)
    with st.expander("Show the underlying table"):
        st.dataframe(current, hide_index=True)
