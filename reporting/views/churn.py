"""Churn model (bonus) tab.

Reads only Gold: `churn_model_metrics` (written by `spark_jobs/gold/train_churn_model.py`) and
`gold_employee_churn_features` for the observed churn rates. Only group totals are shown, never a
single employee.
"""

from __future__ import annotations

import pandas as pd
import plotly.graph_objects as go
import streamlit as st

from reporting.db import read_delta_table

BLUE = "#257de0"
PRIMARY_MODEL = "logistic_regression"
MODEL_LABELS = {"logistic_regression": "Logistic regression", "random_forest": "Random forest"}
FEATURE_LABELS = {
    "department": "Department",
    "seniority_level": "Seniority",
    "work_mode": "Work mode",
    "distance_km": "Distance to office",
    "hourly_rate_eur": "Hourly rate",
    "compa_ratio": "Pay compared with peers",
    "tenure_years": "Tenure",
    "months_since_promotion": "Months since promotion",
    "avg_daily_hours": "Average daily hours",
    "weekend_work_days": "Weekend work days",
    "has_survey_response": "Answered the survey",
    "enps_score": "eNPS score",
    "q02": "Q02 Work-life balance",
    "q03": "Q03 Compensation fairness",
    "q04": "Q04 Manager support",
    "q05": "Q05 Career growth",
    "q06": "Q06 Role clarity",
    "q07": "Q07 Team collaboration",
    "q08": "Q08 Tools and processes",
    "q09": "Q09 Leadership vision",
    "q10": "Q10 Recognition",
}
# Grouping -> (column, bin edges, labels); bins include their lower edge. None = already a category.
GROUPINGS: dict[str, tuple[str, list[float] | None, list[str] | None]] = {
    "Months since promotion": (
        "months_since_promotion",
        [0, 12, 24, 36, float("inf")],
        ["Under 12", "12 to 23", "24 to 35", "36 or more"],
    ),
    "Pay compared with peers": (
        "compa_ratio",
        [0, 0.9, 1.1, float("inf")],
        ["Below 0.90", "0.90 to 1.10", "Above 1.10"],
    ),
    "eNPS answer": (
        "enps_score",
        [0, 7, 9, 11],
        ["Detractor (0 to 6)", "Passive (7 to 8)", "Promoter (9 to 10)"],
    ),
    "Work mode": ("work_mode", None, None),
}


def performance_table(metrics: pd.DataFrame) -> pd.DataFrame:
    """One row per model, one column per metric; the primary model first."""
    rows = metrics[metrics["section"] == "performance"]
    table = rows.pivot(index="model", columns="name", values="value")
    return table.sort_index(key=lambda models: models != PRIMARY_MODEL)


def top_importances(metrics: pd.DataFrame, n: int = 10) -> pd.DataFrame:
    """The `n` most important features, strongest first."""
    rows = metrics[metrics["section"] == "importance"].nlargest(n, "value")
    return rows.assign(label=rows["name"].map(FEATURE_LABELS).fillna(rows["name"]))


def churn_by_group(features: pd.DataFrame, grouping: str) -> pd.DataFrame:
    """Employees, leavers and churn rate (%) per group; employees without a value are left out."""
    column, bins, labels = GROUPINGS[grouping]
    group = features[column]
    if bins is not None:
        group = pd.cut(group, bins, labels=labels, right=False)
    grouped = features.groupby(group, observed=False)["churned_within_quarter"]
    out = grouped.agg(employees="size", leavers="sum").reset_index(names="group")
    out["churn_rate"] = out["leavers"] / out["employees"].where(out["employees"] > 0) * 100
    return out


def _bars(labels: list[str], values: list[float], axis_title: str, number_format: str) -> None:
    figure = go.Figure(
        go.Bar(
            y=labels,
            x=values,
            orientation="h",
            marker={"color": BLUE, "cornerradius": 4},
            texttemplate=f"%{{x:{number_format}}}",
            textposition="outside",
            cliponaxis=False,
            hovertemplate=f"%{{y}}<br>{axis_title}: %{{x:{number_format}}}<extra></extra>",
        )
    )
    figure.update_layout(
        height=90 + len(labels) * 30,
        margin={"l": 0, "r": 50, "t": 10, "b": 0},
        bargap=0.35,
    )
    figure.update_xaxes(title=axis_title, zeroline=True)
    figure.update_yaxes(autorange="reversed", automargin=True)
    st.plotly_chart(figure, key=f"churn_chart_{axis_title}")


def _model_section(metrics: pd.DataFrame) -> None:
    data = metrics[metrics["section"] == "data"].set_index("name")["value"]
    performance = performance_table(metrics)
    primary = performance.loc[PRIMARY_MODEL]
    spread = metrics[(metrics["name"] == "cv_roc_auc") & (metrics["model"] == PRIMARY_MODEL)]

    columns = st.columns(4)
    columns[0].metric("Employees", f"{data['employees']:,.0f}")
    columns[1].metric("Left within 90 days", f"{data['leavers']:,.0f}")
    columns[2].metric(
        "ROC-AUC (cross-validated)",
        f"{primary['cv_roc_auc']:.2f}",
        help="0.50 is guessing, 1.00 is perfect. Average over 25 train/test rounds.",
    )
    columns[3].metric(
        "Leavers found in top 20% risk",
        f"{primary['cv_top20_recall']:.0%}",
        help="Picking 20% of employees at random would find about 20% of the leavers.",
    )
    st.caption(
        f"Main model: {MODEL_LABELS[PRIMARY_MODEL].lower()}. With only {data['leavers']:.0f} "
        f"leavers the score is uncertain: it varies by ±{spread['std'].iloc[0]:.2f} (standard "
        "deviation) between test rounds. Use it to spot patterns, not to judge individuals."
    )

    left, right = st.columns([3, 2])
    with left:
        st.markdown("#### What the model relies on most")
        top = top_importances(metrics)
        _bars(top["label"].tolist(), top["value"].tolist(), "Drop in ROC-AUC when shuffled", ".3f")
    with right:
        st.markdown("#### Model comparison")
        st.dataframe(
            performance.rename(index=MODEL_LABELS)
            .rename_axis("Model")
            .rename(
                columns={
                    "cv_roc_auc": "ROC-AUC (CV)",
                    "split_roc_auc": "ROC-AUC (one split)",
                    "cv_average_precision": "Avg. precision",
                    "cv_top20_recall": "Found in top 20%",
                }
            )[["ROC-AUC (CV)", "ROC-AUC (one split)", "Avg. precision", "Found in top 20%"]]
            .T.rename_axis("Metric")
            .style.format("{:.2f}")
        )
        st.caption(
            "One split tests on only a quarter of the leavers, so it depends heavily on chance. "
            "The cross-validated (CV) score is the one to trust."
        )


def _observed_section(features: pd.DataFrame) -> None:
    st.markdown("#### Who actually left")
    grouping = st.radio("Group by", list(GROUPINGS), horizontal=True, key="churn_group_by")
    groups = churn_by_group(features, grouping)
    _bars(
        [f"{r.group} ({r.leavers} of {r.employees})" for r in groups.itertuples()],
        groups["churn_rate"].tolist(),
        "Share that left within 90 days (%)",
        ".1f",
    )
    missing = len(features) - int(groups["employees"].sum())
    st.caption(
        f"Overall: {features['churned_within_quarter'].mean():.1%}."
        + (f" {missing} employees without a value are not shown." if missing else "")
        + " A difference between groups is not proof of a cause."
    )


def render() -> None:
    st.subheader("Churn Model (Bonus)")
    st.caption(
        "Predicts who leaves in the 90 days after 2026-01-17, using only what was known by then. "
        "The sidebar period does not apply to this fixed snapshot."
    )
    metrics = read_delta_table("gold/churn_model_metrics")
    if metrics is None or metrics.empty:
        st.info("The churn model has not been trained yet (spark_jobs/gold/train_churn_model.py).")
    else:
        _model_section(metrics)

    features = read_delta_table("gold/gold_employee_churn_features")
    if features is None:
        st.info("gold_employee_churn_features is not built yet.")
        return
    features = features[features["label_complete"]]
    if features.empty:
        st.info("Leavers are shown once the 90-day window is complete (2026-04-17).")
        return
    _observed_section(features)
