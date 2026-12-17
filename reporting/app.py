"""Streamlit dashboard for the CorpTech Enterprise Lakehouse.

Reads only Gold tables and `dq/dq_audit_results` through DuckDB `delta_scan` (`reporting.db`).

Each tab lives in its own module `reporting/views/<module>.py` with a `render() -> None`
function, owned by one person (see `VIEWS`). The frame imports every module safely:
- the file does not exist yet  -> the tab shows "coming soon";
- the file fails to import, has no `render()`, or `render()` raises -> the tab shows the error,
  and every other tab keeps working.

Shared filters (the period) are drawn in the sidebar; views read them via `reporting.filters`.
"""

from __future__ import annotations

import importlib
from collections.abc import Callable
from dataclasses import dataclass
from datetime import date

import pandas as pd
import streamlit as st

from reporting.db import get_column_max, get_lakehouse_root, get_table_row_count, table_exists
from reporting.filters import render_period_filter


@dataclass(frozen=True)
class ViewSpec:
    label: str
    module: str
    owner: str
    sources: str


VIEWS: tuple[ViewSpec, ...] = (
    ViewSpec(
        "1. Finance & Profitability",
        "finance",
        "Krystof",
        "gold_project_profitability, gold_department_finance",
    ),
    ViewSpec("2. HR, Attrition & eNPS", "hr", "David", "gold_hr_enps_analytics"),
    ViewSpec("3. CRM Engagement", "crm", "Anna", "gold_client_engagement"),
    ViewSpec("4. Pipeline & DQ Health", "dq", "Barbora", "dq/dq_audit_results"),
    ViewSpec("Churn model (bonus)", "churn", "Simon", "gold_employee_churn_features"),
)

EXPECTED_TABLES: list[tuple[str, str, str]] = [
    ("Gold", "gold/gold_project_profitability", "Project revenue, labor cost & margin"),
    ("Gold", "gold/gold_department_finance", "Department expenses & utilization"),
    ("Gold", "gold/gold_client_engagement", "CRM events, API latency & ARR delta"),
    ("Gold", "gold/gold_hr_enps_analytics", "eNPS, Q02-Q10 drivers & attrition"),
    ("Gold", "gold/gold_employee_churn_features", "Point-in-time ML churn features"),
    ("DQ Audit", "dq/dq_audit_results", "Pipeline data quality audit log"),
]
GOLD_TABLES = [path for layer, path, _ in EXPECTED_TABLES if layer == "Gold"]

ViewLoad = tuple[Callable[[], None] | None, str | None]


def load_view(module: str) -> ViewLoad:
    """Import `reporting.views.<module>` and return `(render, error)`.

    `(None, None)` means the file does not exist yet (coming soon). `(None, error)` means it
    exists but cannot be used. Any import problem is caught so one broken tab can't take
    down the dashboard.
    """
    name = f"reporting.views.{module}"
    try:
        mod = importlib.import_module(name)
    except ModuleNotFoundError as exc:
        if exc.name == name:
            return None, None
        return None, f"`{name}` failed to import: {type(exc).__name__}: {exc}"
    except Exception as exc:  # noqa: BLE001 - a teammate's syntax/import error stays in its tab
        return None, f"`{name}` failed to import: {type(exc).__name__}: {exc}"
    render = getattr(mod, "render", None)
    if not callable(render):
        return None, f"`{name}` has no `render()` function."
    return render, None


def render_view(spec: ViewSpec) -> None:
    """Show one tab: its view, "coming soon", or the error that stops it."""
    render, error = load_view(spec.module)
    if error is not None:
        st.error(f"The {spec.label} tab could not be loaded. {error}")
        return
    if render is None:
        st.info(
            f"**Coming soon.** {spec.owner} is building this tab in "
            f"`reporting/views/{spec.module}.py` (reads {spec.sources})."
        )
        return
    try:
        render()
    except Exception as exc:  # noqa: BLE001 - keep the other tabs alive
        st.error(f"The {spec.label} tab failed while rendering.")
        st.exception(exc)


@st.cache_data(ttl=60, show_spinner=False)
def table_status() -> pd.DataFrame:
    """Availability, row count and latest `_as_of_date` of every expected table."""
    rows: list[dict[str, object]] = []
    for layer, rel_path, description in EXPECTED_TABLES:
        exists = table_exists(rel_path)
        as_of = get_column_max(rel_path, "_as_of_date") if exists and layer == "Gold" else None
        rows.append(
            {
                "Layer": layer,
                "Table": rel_path,
                "Status": "Ready" if exists else "Not built yet",
                "Rows": get_table_row_count(rel_path) if exists else 0,
                "As of": as_of,
                "Purpose": description,
            }
        )
    return pd.DataFrame(rows)


def latest_as_of(status: pd.DataFrame) -> date | None:
    """Newest `_as_of_date` across the built Gold tables, used as the default period end."""
    values = pd.to_datetime(status["As of"], errors="coerce").dropna()
    return values.max().date() if not values.empty else None


def render_overview_tab(status: pd.DataFrame) -> None:
    """Home page: which Gold / DQ tables exist and which tabs are live."""
    st.subheader("Lakehouse table availability")
    st.caption(f"Reading Delta tables from `{get_lakehouse_root().resolve()}`")
    st.dataframe(status, width="stretch", hide_index=True)

    st.subheader("Dashboard tabs")
    tabs = []
    for spec in VIEWS:
        render, error = load_view(spec.module)
        state = "Error" if error else ("Live" if render else "Coming soon")
        tabs.append({"Tab": spec.label, "Owner": spec.owner, "Reads": spec.sources, "State": state})
    st.dataframe(pd.DataFrame(tabs), width="stretch", hide_index=True)


def main() -> None:
    st.set_page_config(
        page_title="CorpTech Lakehouse Analytics",
        page_icon=":bar_chart:",
        layout="wide",
    )
    st.title("CorpTech Consulting — Enterprise Lakehouse")
    st.caption("Gold marts and DQ audit results, read with DuckDB `delta_scan`.")

    status = table_status()
    with st.sidebar:
        st.header("Filters")
        start, end = render_period_filter(latest_as_of(status))
        st.caption(f"Showing {start:%Y-%m-%d} – {end:%Y-%m-%d}")
        st.divider()
        st.header("Lakehouse")
        st.code(str(get_lakehouse_root()), language="text")
        if st.button("Refresh data"):
            st.cache_data.clear()
            st.rerun()
        for _, row in status.iterrows():
            st.text(f"[{'Ready' if row['Status'] == 'Ready' else 'Missing'}] {row['Table']}")

    tabs = st.tabs(["Overview", *(spec.label for spec in VIEWS)])
    with tabs[0]:
        render_overview_tab(status)
    for tab, spec in zip(tabs[1:], VIEWS):
        with tab:
            render_view(spec)


if __name__ == "__main__":
    main()
