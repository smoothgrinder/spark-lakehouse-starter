"""Reporting layer: dashboard frame, shared filters and the Finance tab (no Spark needed).

The Spark image has no pandas / Streamlit, so in `docker compose run spark-master pytest` this
module is skipped; it runs natively and in CI (`uv sync --dev` installs the reporting deps).
"""

from __future__ import annotations

import sys
import types
from datetime import date
from pathlib import Path

import pytest

pd = pytest.importorskip("pandas")
pytest.importorskip("streamlit")
pytest.importorskip("plotly")

from streamlit.testing.v1 import AppTest  # noqa: E402

from reporting import app  # noqa: E402
from reporting.filters import filter_by_period  # noqa: E402
from reporting.views import finance  # noqa: E402

APP_FILE = str(Path(__file__).resolve().parents[1] / "reporting" / "app.py")
JAN_FEB = (date(2026, 1, 1), date(2026, 2, 28))


def profit_rows() -> pd.DataFrame:
    cols = [
        "project_id",
        "year_month",
        "client_id",
        "budget_eur",
        "invoiced_revenue_eur",
        "credit_notes_eur",
        "net_revenue_eur",
        "billable_hours",
        "labor_cost_eur",
        "gross_margin_eur",
        "gross_margin_pct",
        "labor_cost_to_date_eur",
        "budget_utilization_pct",
        "unrated_hours",
    ]
    rows = [
        # P1: profitable, 2 months; burn at end of Feb = 3000 / 10000.
        ("P1", "2026-01", "C1", 10000.0, 5000.0, -1000.0, 4000.0, 20.0, 1000.0, 3000.0, 75.0,
         1000.0, 10.0, 0.0),
        ("P1", "2026-02", "C1", 10000.0, 2000.0, 0.0, 2000.0, 40.0, 2000.0, 0.0, 0.0,
         3000.0, 30.0, 0.0),
        # P2: loss-making and over budget.
        ("P2", "2026-02", "C2", 1000.0, 500.0, 0.0, 500.0, 30.0, 1500.0, -1000.0, -200.0,
         1500.0, 150.0, 2.0),
        # P3: hours only, no revenue, no budget (orphan project).
        ("P3", "2026-01", None, None, 0.0, 0.0, 0.0, 5.0, 100.0, -100.0, None,
         100.0, None, 0.0),
        # P1 in March: outside the Jan-Feb period.
        ("P1", "2026-03", "C1", 10000.0, 9999.0, 0.0, 9999.0, 1.0, 50.0, 9949.0, 99.5,
         3050.0, 30.5, 0.0),
    ]  # fmt: skip
    return pd.DataFrame(rows, columns=cols)


def dept_rows() -> pd.DataFrame:
    cols = [
        "department",
        "category",
        "year_month",
        "total_expense_eur",
        "expense_count",
        "headcount",
        "billable_hours",
        "available_hours",
        "billable_utilization_pct",
    ]
    rows = [
        # Department-month values repeat on every category row.
        ("Eng", "Travel", "2026-01", 100.0, 2, 10, 800.0, 1600.0, 50.0),
        ("Eng", "Software", "2026-01", 50.0, 1, 10, 800.0, 1600.0, 50.0),
        ("Eng", "Travel", "2026-02", 25.0, 1, 12, 400.0, 400.0, 100.0),
        ("Sales", "Travel", "2026-01", 10.0, 1, 2, 0.0, 0.0, None),
    ]  # fmt: skip
    return pd.DataFrame(rows, columns=cols)


# ------------------------------------------------------------------------- shared filters


def test_filter_by_period_keeps_overlapping_months() -> None:
    df = pd.DataFrame({"year_month": ["2025-12", "2026-01", "2026-02", "2026-03"]})
    period = (date(2026, 1, 15), date(2026, 2, 3))
    assert filter_by_period(df, "year_month", period)["year_month"].tolist() == [
        "2026-01",
        "2026-02",
    ]


def test_filter_by_period_on_dates_is_inclusive() -> None:
    df = pd.DataFrame({"d": pd.to_datetime(["2026-01-01", "2026-01-14", "2026-01-15"]).date})
    period = (date(2026, 1, 1), date(2026, 1, 14))
    assert len(filter_by_period(df, "d", period)) == 2


# ------------------------------------------------------------------------- finance logic


def test_kpi_totals() -> None:
    k = finance.kpi_totals(filter_by_period(profit_rows(), "year_month", JAN_FEB))
    assert k["invoiced_revenue_eur"] == 7500.0
    assert k["credit_notes_eur"] == -1000.0
    assert k["net_revenue_eur"] == 6500.0
    assert k["labor_cost_eur"] == 4600.0
    assert k["gross_margin_eur"] == 1900.0
    assert k["gross_margin_pct"] == round(1900 / 6500 * 100, 2)
    assert k["project_count"] == 3
    assert k["unrated_hours"] == 2.0


def test_kpi_margin_pct_is_none_without_revenue() -> None:
    k = finance.kpi_totals(profit_rows().query("project_id == 'P3'"))
    assert k["gross_margin_pct"] is None


def test_margin_pct_empty_when_net_revenue_not_positive() -> None:
    # Credit notes larger than invoices: a loss over negative revenue must not look positive.
    assert finance.margin_pct(-42915.56, -34379.04) is None
    assert finance.margin_pct(0.0, 0.0) is None
    assert finance.margin_pct(50.0, 200.0) == 25.0
    rows = (
        profit_rows()
        .iloc[[2]]
        .assign(
            project_id="P4",
            credit_notes_eur=-900.0,
            net_revenue_eur=-400.0,
            gross_margin_eur=-1900.0,
        )
    )
    summary = finance.project_summary(rows, JAN_FEB)
    assert pd.isna(summary["gross_margin_pct"].item())
    assert finance.rank_projects(summary, "gross_margin_pct", 5, top=True).empty


def test_monthly_trend_sorted_by_month() -> None:
    trend = finance.monthly_trend(filter_by_period(profit_rows(), "year_month", JAN_FEB))
    assert trend["year_month"].tolist() == ["2026-01", "2026-02"]
    assert trend["net_revenue_eur"].tolist() == [4000.0, 2500.0]


def test_project_summary_sums_period_and_burn_at_period_end() -> None:
    summary = finance.project_summary(profit_rows(), JAN_FEB).set_index("project_id")
    assert list(summary.index) == ["P1", "P2", "P3"]
    p1 = summary.loc["P1"]
    assert p1["net_revenue_eur"] == 6000.0  # March excluded
    assert p1["gross_margin_pct"] == 50.0
    assert p1["budget_utilization_pct"] == 30.0  # Feb cumulative 3000 / 10000
    assert summary.loc["P2", "budget_utilization_pct"] == 150.0
    assert pd.isna(summary.loc["P3", "budget_utilization_pct"])
    assert pd.isna(summary.loc["P3", "gross_margin_pct"])


def test_project_summary_burn_uses_months_before_period() -> None:
    # Only February selected: P1's burn is still cumulative from January.
    summary = finance.project_summary(profit_rows(), (date(2026, 2, 1), date(2026, 2, 28)))
    assert summary.set_index("project_id").loc["P1", "budget_utilization_pct"] == 30.0
    assert "P3" not in summary["project_id"].tolist()


def test_rank_projects() -> None:
    summary = finance.project_summary(profit_rows(), JAN_FEB)
    top = finance.rank_projects(summary, "gross_margin_eur", 2, top=True)
    bottom = finance.rank_projects(summary, "gross_margin_eur", 1, top=False)
    assert top["project_id"].tolist() == ["P1", "P3"]
    assert bottom["project_id"].tolist() == ["P2"]
    # Margin % ranks only projects with positive revenue, so P3 (no revenue) is left out.
    by_pct = finance.rank_projects(summary, "gross_margin_pct", 10, top=True)
    assert by_pct["project_id"].tolist() == ["P1", "P2"]


def test_department_expenses_and_utilization_not_double_counted() -> None:
    dept = dept_rows()
    expenses = finance.department_expenses(dept)
    assert expenses["total_expense_eur"].sum() == 185.0
    assert expenses["expense_count"].sum() == 5
    eng_travel = expenses.query("department == 'Eng' and category == 'Travel'")
    assert eng_travel["total_expense_eur"].item() == 125.0

    util = finance.department_utilization(dept).set_index("department")
    # Eng Jan counted once (not twice for its 2 categories): (800 + 400) / (1600 + 400).
    assert util.loc["Eng", "billable_hours"] == 1200.0
    assert util.loc["Eng", "billable_utilization_pct"] == 60.0
    assert util.loc["Eng", "headcount"] == 12  # last month
    assert pd.isna(util.loc["Sales", "billable_utilization_pct"])


# ------------------------------------------------------------------------- safe view import


def test_load_view_missing_file_is_coming_soon() -> None:
    assert app.load_view("does_not_exist_yet") == (None, None)


def test_load_view_existing_view() -> None:
    render, error = app.load_view("finance")
    assert error is None and render is finance.render


def test_load_view_without_render(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setitem(sys.modules, "reporting.views.norender", types.ModuleType("norender"))
    render, error = app.load_view("norender")
    assert render is None and "no `render()`" in error


def test_load_view_broken_dependency_is_an_error(monkeypatch: pytest.MonkeyPatch) -> None:
    def fake_import(name: str) -> None:
        raise ModuleNotFoundError("No module named 'sklearn'", name="sklearn")

    monkeypatch.setattr(app.importlib, "import_module", fake_import)
    render, error = app.load_view("churn")
    assert render is None and "sklearn" in error


# ------------------------------------------------------------------------- whole app


def run_app(monkeypatch: pytest.MonkeyPatch, lakehouse: Path) -> AppTest:
    monkeypatch.setenv("LAKEHOUSE_ROOT", str(lakehouse))
    at = AppTest.from_file(APP_FILE, default_timeout=60)
    at.run()
    assert not at.exception, [e.value for e in at.exception]
    return at


def test_app_with_empty_lakehouse(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    at = run_app(monkeypatch, tmp_path)
    labels = [t.label for t in at.tabs]
    assert labels == ["Overview", *(spec.label for spec in app.VIEWS)]

    finance_tab = at.tabs[1]
    assert any("not built yet" in i.value for i in finance_tab.info)
    for tab, spec in zip(at.tabs[1:], app.VIEWS):
        if spec.module == "finance":
            continue
        # Teammates' tabs say "coming soon" until their file exists (or render if it does).
        if app.load_view(spec.module) == (None, None):
            assert any("Coming soon" in i.value for i in tab.info), spec.module


def test_app_finance_tab_with_data(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    tables = {finance.PROFIT_TABLE: profit_rows(), finance.DEPT_TABLE: dept_rows()}
    monkeypatch.setattr(finance, "load_table", lambda path: tables[path])
    at = run_app(monkeypatch, tmp_path)

    finance_tab = at.tabs[1]
    metrics = {m.label: m.value for m in finance_tab.metric}
    # Default period runs from 2026-01-01 to today, so March is included.
    assert metrics["Net revenue"] == "€16,499"
    assert metrics["Credit notes"] == "-€1,000"
    assert metrics["Projects over budget"] == "1"
    assert metrics["Total expenses"] == "€185"
    assert not finance_tab.error
