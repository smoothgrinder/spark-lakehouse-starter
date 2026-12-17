"""Finance & Project Profitability tab (owner: Krystof).

Reads `gold/gold_project_profitability` (grain project × month) and
`gold/gold_department_finance` (grain department × category × month), both filtered to the
shared sidebar period (months that overlap it).

KPI definitions shown here (the marts hold the row-level ones, see their module docstrings):
- Revenue: invoiced revenue (positive invoices) + credit notes (negative) = net revenue.
- Gross margin = net revenue - point-in-time labor cost. Margin % = margin / net revenue and is
  left empty when net revenue is <= 0 (credit notes larger than invoices): dividing a loss by a
  negative revenue would show a positive margin %.
- Overall project summary: each project's months in the period added up. Budget burn is the
  cumulative labor cost (`labor_cost_to_date_eur`) at the project's last month up to the period
  end, divided by `budget_eur`; it is cumulative from the project's first month, not from the
  period start, because a budget is spent over the whole project.
- Department expenses: `total_expense_eur` summed per department and category. Headcount and
  utilization are department-month values repeated on every category row, so they are taken
  once per (department, month): utilization = Σ billable hours / Σ available hours, headcount
  is the value of the last month in the period.
"""

from __future__ import annotations

from datetime import date

import pandas as pd
import plotly.graph_objects as go
import streamlit as st

from reporting.db import read_delta_table
from reporting.filters import filter_by_period, get_period, period_months

PROFIT_TABLE = "gold/gold_project_profitability"
DEPT_TABLE = "gold/gold_department_finance"

MONEY = st.column_config.NumberColumn(format="euro")
PCT = st.column_config.NumberColumn(format="%.1f%%")
HOURS = st.column_config.NumberColumn(format="%.1f")

PROJECT_COLUMNS = {
    "project_id": "Project",
    "client_id": "Client",
    "budget_eur": "Budget",
    "invoiced_revenue_eur": "Invoiced",
    "credit_notes_eur": "Credit notes",
    "net_revenue_eur": "Net revenue",
    "labor_cost_eur": "Labor cost",
    "gross_margin_eur": "Gross margin",
    "gross_margin_pct": "Margin %",
    "billable_hours": "Hours",
    "budget_utilization_pct": "Budget burn %",
}
RANK_OPTIONS = {"Gross margin (EUR)": "gross_margin_eur", "Gross margin (%)": "gross_margin_pct"}


# ---------------------------------------------------------------------------- calculations


def _pct(numerator: float, denominator: float) -> float | None:
    if denominator is None or pd.isna(denominator) or denominator == 0:
        return None
    return round(numerator / denominator * 100, 2)


def margin_pct(margin: float, net_revenue: float) -> float | None:
    """Gross margin % of net revenue; None unless net revenue is positive."""
    if net_revenue is None or pd.isna(net_revenue) or net_revenue <= 0:
        return None
    return _pct(margin, net_revenue)


def kpi_totals(profit: pd.DataFrame) -> dict[str, float | None]:
    """Headline totals over the given project-month rows."""
    total = {
        c: float(profit[c].sum())
        for c in (
            "invoiced_revenue_eur",
            "credit_notes_eur",
            "net_revenue_eur",
            "labor_cost_eur",
            "gross_margin_eur",
            "billable_hours",
            "unrated_hours",
        )
    }
    total["gross_margin_pct"] = margin_pct(total["gross_margin_eur"], total["net_revenue_eur"])
    total["project_count"] = float(profit["project_id"].nunique())
    return total


def monthly_trend(profit: pd.DataFrame) -> pd.DataFrame:
    """Revenue, credit notes, labor cost and margin per month (sorted)."""
    cols = [
        "invoiced_revenue_eur",
        "credit_notes_eur",
        "net_revenue_eur",
        "labor_cost_eur",
        "gross_margin_eur",
    ]
    return profit.groupby("year_month", as_index=False)[cols].sum().sort_values("year_month")


def project_summary(profit: pd.DataFrame, period: tuple[date, date]) -> pd.DataFrame:
    """One row per project active in the period: totals, margin and budget burn at period end.

    `profit` must be the unfiltered mart, because the budget burn needs the cumulative labor
    cost of the last month up to the period end, even if that month is before the period.
    """
    first, last = period_months(period)
    in_period = profit[(profit["year_month"] >= first) & (profit["year_month"] <= last)]
    if in_period.empty:
        return pd.DataFrame(columns=list(PROJECT_COLUMNS))

    sums = in_period.groupby("project_id", as_index=False).agg(
        client_id=("client_id", "first"),
        budget_eur=("budget_eur", "first"),
        invoiced_revenue_eur=("invoiced_revenue_eur", "sum"),
        credit_notes_eur=("credit_notes_eur", "sum"),
        net_revenue_eur=("net_revenue_eur", "sum"),
        labor_cost_eur=("labor_cost_eur", "sum"),
        gross_margin_eur=("gross_margin_eur", "sum"),
        billable_hours=("billable_hours", "sum"),
    )
    to_date = (
        profit[profit["year_month"] <= last]
        .sort_values("year_month")
        .groupby("project_id", as_index=False)
        .last()[["project_id", "labor_cost_to_date_eur"]]
    )
    out = sums.merge(to_date, on="project_id", how="left")
    out["gross_margin_pct"] = [
        margin_pct(m, n) for m, n in zip(out["gross_margin_eur"], out["net_revenue_eur"])
    ]
    out["budget_utilization_pct"] = [
        _pct(c, b) for c, b in zip(out["labor_cost_to_date_eur"], out["budget_eur"])
    ]
    for c in ("gross_margin_pct", "budget_utilization_pct"):
        out[c] = pd.to_numeric(out[c], errors="coerce")
    money = [c for c in PROJECT_COLUMNS if c.endswith("_eur")]
    out[money] = out[money].round(2)
    return out[list(PROJECT_COLUMNS)].sort_values("project_id").reset_index(drop=True)


def rank_projects(summary: pd.DataFrame, by: str, n: int, top: bool) -> pd.DataFrame:
    """Top or bottom `n` projects by `by`. Margin % only ranks projects with positive revenue."""
    ranked = summary.dropna(subset=[by])
    return ranked.sort_values([by, "project_id"], ascending=[not top, True]).head(n)


def department_expenses(dept: pd.DataFrame) -> pd.DataFrame:
    """Expense total and count per (department, category)."""
    return (
        dept.groupby(["department", "category"], as_index=False)
        .agg(total_expense_eur=("total_expense_eur", "sum"), expense_count=("expense_count", "sum"))
        .sort_values(["department", "category"])
        .reset_index(drop=True)
    )


def department_utilization(dept: pd.DataFrame) -> pd.DataFrame:
    """Per department: headcount (last month), billable / available hours and utilization %.

    The department-month values repeat on every category row, so take them once per month.
    """
    cols = ["department", "year_month", "headcount", "billable_hours", "available_hours"]
    monthly = dept[cols].drop_duplicates(["department", "year_month"]).sort_values("year_month")
    out = monthly.groupby("department", as_index=False).agg(
        headcount=("headcount", "last"),
        billable_hours=("billable_hours", "sum"),
        available_hours=("available_hours", "sum"),
    )
    out["billable_utilization_pct"] = pd.to_numeric(
        [_pct(b, a) for b, a in zip(out["billable_hours"], out["available_hours"])],
        errors="coerce",
    )
    return out.sort_values("department").reset_index(drop=True)


# ---------------------------------------------------------------------------- rendering


@st.cache_data(ttl=60, show_spinner=False)
def load_table(relative_path: str) -> pd.DataFrame | None:
    return read_delta_table(relative_path)


def _eur(value: float | None) -> str:
    if value is None or pd.isna(value):
        return "–"
    return f"{'-' if value < 0 else ''}€{abs(value):,.0f}"


def _render_kpis(profit: pd.DataFrame) -> None:
    k = kpi_totals(profit)
    cols = st.columns(6)
    cols[0].metric("Invoiced revenue", _eur(k["invoiced_revenue_eur"]))
    cols[1].metric(
        "Credit notes", _eur(k["credit_notes_eur"]), help="Negative invoices, already netted."
    )
    cols[2].metric("Net revenue", _eur(k["net_revenue_eur"]))
    cols[3].metric(
        "Labor cost",
        _eur(k["labor_cost_eur"]),
        help="Hours × the employee's hourly rate valid on the work date (SCD2).",
    )
    margin_pct = k["gross_margin_pct"]
    cols[4].metric(
        "Gross margin",
        _eur(k["gross_margin_eur"]),
        delta=None if margin_pct is None else f"{margin_pct:.1f}% of net revenue",
    )
    cols[5].metric("Projects", f"{k['project_count']:.0f}")
    if k["unrated_hours"] > 0:
        st.caption(
            f"{k['unrated_hours']:,.1f} of {k['billable_hours']:,.1f} hours have no hourly "
            "rate valid on their work date and add no labor cost."
        )


def _render_trend(profit: pd.DataFrame) -> None:
    trend = monthly_trend(profit)
    fig = go.Figure()
    fig.add_bar(x=trend["year_month"], y=trend["invoiced_revenue_eur"], name="Invoiced revenue")
    fig.add_bar(x=trend["year_month"], y=trend["credit_notes_eur"], name="Credit notes")
    fig.add_scatter(
        x=trend["year_month"], y=trend["net_revenue_eur"], name="Net revenue", mode="lines+markers"
    )
    fig.add_scatter(
        x=trend["year_month"], y=trend["labor_cost_eur"], name="Labor cost", mode="lines+markers"
    )
    fig.update_layout(
        barmode="relative",
        height=380,
        margin=dict(t=30, b=10),
        yaxis_title="EUR",
        xaxis=dict(type="category", title=None),
        legend=dict(orientation="h", y=1.1),
    )
    st.plotly_chart(fig, width="stretch")


def _render_projects(profit_all: pd.DataFrame, period: tuple[date, date]) -> None:
    summary = project_summary(profit_all, period)
    if summary.empty:
        st.info("No project activity in the selected period.")
        return
    config = {
        **{c: MONEY for c in PROJECT_COLUMNS if c.endswith("_eur")},
        "gross_margin_pct": PCT,
        "budget_utilization_pct": PCT,
        "billable_hours": HOURS,
    }

    def show(df: pd.DataFrame) -> None:
        st.dataframe(
            df.rename(columns=PROJECT_COLUMNS),
            width="stretch",
            hide_index=True,
            column_config={PROJECT_COLUMNS[c]: cfg for c, cfg in config.items()},
        )

    left, right = st.columns([2, 1])
    rank_label = left.radio("Rank by", list(RANK_OPTIONS), horizontal=True, key="finance_rank")
    n = right.slider("Projects", 3, 20, 10, key="finance_top_n")
    by = RANK_OPTIONS[rank_label]

    top_col, bottom_col = st.columns(2)
    with top_col:
        st.markdown(f"**Top {n} by {rank_label.lower()}**")
        show(rank_projects(summary, by, n, top=True))
    with bottom_col:
        st.markdown(f"**Bottom {n} by {rank_label.lower()}**")
        show(rank_projects(summary, by, n, top=False))
    if by == "gross_margin_pct":
        st.caption(
            "Margin % is empty (and not ranked) for projects with net revenue <= 0 in the period."
        )

    st.markdown("**Budget burn at period end**")
    burn = summary.dropna(subset=["budget_utilization_pct"])
    over = int((burn["budget_utilization_pct"] > 100).sum())
    no_budget = int(summary["budget_utilization_pct"].isna().sum())
    m1, m2, m3 = st.columns(3)
    m1.metric("Projects over budget", over)
    m2.metric(
        "Median burn", f"{burn['budget_utilization_pct'].median():.1f}%" if len(burn) else "–"
    )
    m3.metric("Without budget", no_budget, help="Project missing from Silver or budget is 0.")
    if not burn.empty:
        top_burn = burn.sort_values("budget_utilization_pct", ascending=False).head(15)
        fig = go.Figure(
            go.Bar(
                x=top_burn["budget_utilization_pct"],
                y=top_burn["project_id"],
                orientation="h",
                marker_color=[
                    "#d62728" if v > 100 else "#1f77b4" for v in top_burn["budget_utilization_pct"]
                ],
            )
        )
        fig.add_vline(x=100, line_dash="dash", annotation_text="Budget")
        fig.update_layout(
            height=420,
            margin=dict(t=30, b=10),
            xaxis_title="Labor cost to date / budget (%)",
            yaxis=dict(autorange="reversed", title=None),
        )
        st.plotly_chart(fig, width="stretch")

    with st.expander(f"All {len(summary)} projects in the period"):
        show(summary)


def _render_departments(dept: pd.DataFrame) -> None:
    expenses = department_expenses(dept)
    st.metric("Total expenses", _eur(expenses["total_expense_eur"].sum()))
    fig = go.Figure()
    for category, rows in expenses.groupby("category"):
        fig.add_bar(x=rows["department"], y=rows["total_expense_eur"], name=str(category))
    fig.update_layout(
        barmode="stack",
        height=380,
        margin=dict(t=30, b=10),
        yaxis_title="EUR",
        legend=dict(orientation="h", y=1.1),
    )
    st.plotly_chart(fig, width="stretch")

    pivot = expenses.pivot_table(
        index="department",
        columns="category",
        values="total_expense_eur",
        aggfunc="sum",
        fill_value=0,
    )
    pivot["Total"] = pivot.sum(axis=1)
    st.dataframe(
        pivot.reset_index(),
        width="stretch",
        hide_index=True,
        column_config={c: MONEY for c in pivot.columns},
    )

    st.markdown("**Billable utilization by department**")
    st.dataframe(
        department_utilization(dept),
        width="stretch",
        hide_index=True,
        column_config={
            "department": "Department",
            "headcount": st.column_config.NumberColumn("Headcount (last month)"),
            "billable_hours": st.column_config.NumberColumn("Billable hours", format="%.1f"),
            "available_hours": st.column_config.NumberColumn("Available hours", format="%.1f"),
            "billable_utilization_pct": st.column_config.NumberColumn(
                "Utilization", format="%.1f%%"
            ),
        },
    )


def render() -> None:
    st.subheader("Finance & Project Profitability")
    period = get_period()
    first, last = period_months(period)
    st.caption(f"Months {first} – {last} (sidebar period). Amounts in EUR.")

    profit_all = load_table(PROFIT_TABLE)
    if profit_all is None:
        st.info("`gold_project_profitability` is not built yet.")
    else:
        profit = filter_by_period(profit_all, "year_month", period)
        if profit.empty:
            st.info("No project-month rows in the selected period.")
        else:
            _render_kpis(profit)
            st.markdown("#### Net revenue vs. credit notes and labor cost")
            _render_trend(profit)
            st.markdown("#### Project summary")
            _render_projects(profit_all, period)

    st.markdown("#### Department expenses")
    dept_all = load_table(DEPT_TABLE)
    if dept_all is None:
        st.info("`gold_department_finance` is not built yet.")
        return
    dept = filter_by_period(dept_all, "year_month", period)
    if dept.empty:
        st.info("No department expenses in the selected period.")
        return
    _render_departments(dept)
