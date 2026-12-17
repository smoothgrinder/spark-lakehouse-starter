"""Shared dashboard filters, set once in the sidebar by `reporting/app.py`.

Views read the selection with `get_period()` and apply it with `filter_by_period()`, so every
tab shows the same date range. The period is inclusive on both ends.

    from reporting.filters import filter_by_period

    df = filter_by_period(df, "event_date")      # DATE / timestamp column
    df = filter_by_period(df, "year_month")      # 'yyyy-MM' string column (whole months)
"""

from __future__ import annotations

from datetime import date

import pandas as pd
import streamlit as st

PERIOD_KEY = "shared_period"
# First day of the dev data; the holdout (2026-07-20 onward) only extends the range.
DATA_START = date(2026, 1, 1)


def default_period(latest: date | None) -> tuple[date, date]:
    """Whole history up to the newest Gold `_as_of_date` (or today if nothing is built)."""
    end = latest or date.today()
    return (min(DATA_START, end), end)


def render_period_filter(latest: date | None) -> tuple[date, date]:
    """Draw the period picker (call inside `st.sidebar`) and store it in session state."""
    start_default, end_default = default_period(latest)
    picked = st.date_input(
        "Period",
        value=(start_default, end_default),
        help="Applies to every tab. Monthly tables include each month that overlaps the period.",
    )
    # While the user is picking, the widget briefly returns only the start date.
    if isinstance(picked, (tuple, list)) and len(picked) == 2:
        period = (picked[0], picked[1])
    elif isinstance(picked, (tuple, list)) and len(picked) == 1:
        period = (picked[0], end_default)
    elif isinstance(picked, date):
        period = (picked, end_default)
    else:
        period = (start_default, end_default)
    st.session_state[PERIOD_KEY] = period
    return period


def get_period() -> tuple[date, date]:
    """The period chosen in the sidebar (whole history if the sidebar has not run yet)."""
    return st.session_state.get(PERIOD_KEY, default_period(None))


def period_months(period: tuple[date, date]) -> tuple[str, str]:
    """First and last month of the period as 'yyyy-MM' strings."""
    start, end = period
    return start.strftime("%Y-%m"), end.strftime("%Y-%m")


def filter_by_period(
    df: pd.DataFrame, column: str, period: tuple[date, date] | None = None
) -> pd.DataFrame:
    """Keep rows inside the period. 'yyyy-MM' string columns keep every overlapping month."""
    period = period or get_period()
    if df.empty:
        return df
    values = df[column]
    is_text = pd.api.types.is_string_dtype(values) or values.dtype == object
    if is_text and values.dropna().astype(str).str.fullmatch(r"\d{4}-\d{2}").all():
        first, last = period_months(period)
        mask = (values >= first) & (values <= last)
    else:
        as_dates = pd.to_datetime(values).dt.date
        mask = (as_dates >= period[0]) & (as_dates <= period[1])
    return df[mask.fillna(False)]
