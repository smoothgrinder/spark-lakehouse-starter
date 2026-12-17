"""CRM Client Engagement tab (owner: Anna; first version built by Krystof).

Reads `gold/gold_client_engagement` (grain client × tier × event type × day), filtered to the
shared sidebar period and the tiers picked in the tab.

- Event volume by client tier and `event_type`.
- `VIP_CORP_001` traffic share: its events / all events, overall and per day.
- API latency: the mart has the average per grain row, so daily and per-tier averages are
  weighted by `event_count` (Σ avg × count / Σ count), which equals the average over the events.
- Critical support tickets per day and tier, and the net pipeline ARR delta.
"""

from __future__ import annotations

import pandas as pd
import plotly.graph_objects as go
import streamlit as st

from reporting.db import read_delta_table
from reporting.filters import filter_by_period, get_period

TABLE = "gold/gold_client_engagement"
VIP_CLIENT = "VIP_CORP_001"
TIER_ORDER = ["Enterprise", "Gold", "Silver", "Standard"]


# ---------------------------------------------------------------------------- calculations


def _tiers(values: pd.Series) -> list[str]:
    present = list(dict.fromkeys(values.dropna()))
    return [t for t in TIER_ORDER if t in present] + sorted(set(present) - set(TIER_ORDER))


def weighted_latency(df: pd.DataFrame) -> float | None:
    """Average API latency over the events (rows weighted by `event_count`)."""
    api = df.dropna(subset=["avg_api_latency_ms"])
    count = api["event_count"].sum()
    if count == 0:
        return None
    return round(float((api["avg_api_latency_ms"] * api["event_count"]).sum() / count), 2)


def kpis(df: pd.DataFrame) -> dict[str, float | None]:
    total = int(df["event_count"].sum())
    vip = int(df.loc[df["client_id"] == VIP_CLIENT, "event_count"].sum())
    return {
        "events": total,
        "clients": df["client_id"].nunique(),
        "vip_events": vip,
        "vip_share_pct": round(vip / total * 100, 2) if total else None,
        "avg_latency_ms": weighted_latency(df),
        "critical_tickets": int(df["critical_ticket_count"].sum()),
        "arr_delta_eur": round(float(df["pipeline_arr_delta_eur"].sum()), 2),
    }


def volume_by_tier_and_type(df: pd.DataFrame) -> pd.DataFrame:
    """Events per tier (rows) and event type (columns), tiers in business order."""
    pivot = df.pivot_table(
        index="client_tier", columns="event_type", values="event_count", aggfunc="sum", fill_value=0
    )
    return pivot.reindex(_tiers(df["client_tier"]))


def daily_vip_share(df: pd.DataFrame) -> pd.DataFrame:
    """Per day: all events, VIP events and the VIP share in %."""
    is_vip = df["client_id"] == VIP_CLIENT
    daily = (
        df.assign(vip_events=df["event_count"].where(is_vip, 0))
        .groupby("event_date", as_index=False)[["event_count", "vip_events"]]
        .sum()
    )
    daily["vip_share_pct"] = (daily["vip_events"] / daily["event_count"] * 100).round(2)
    return daily.sort_values("event_date").reset_index(drop=True)


def daily_latency_by_tier(df: pd.DataFrame) -> pd.DataFrame:
    """Weighted average API latency per day and tier (long format)."""
    api = df.dropna(subset=["avg_api_latency_ms"])
    api = api.assign(weighted=api["avg_api_latency_ms"] * api["event_count"])
    out = api.groupby(["event_date", "client_tier"], as_index=False)[
        ["weighted", "event_count"]
    ].sum()
    out["avg_api_latency_ms"] = (out["weighted"] / out["event_count"]).round(2)
    return out.drop(columns="weighted").sort_values(["event_date", "client_tier"])


def daily_critical_by_tier(df: pd.DataFrame) -> pd.DataFrame:
    """Critical tickets per day (rows) and tier (columns)."""
    tickets = df[df["event_type"] == "support_ticket"]
    pivot = tickets.pivot_table(
        index="event_date",
        columns="client_tier",
        values="critical_ticket_count",
        aggfunc="sum",
        fill_value=0,
    )
    return pivot.reindex(columns=_tiers(tickets["client_tier"])).sort_index()


def top_clients(df: pd.DataFrame, n: int = 15) -> pd.DataFrame:
    """Most active clients with their latency, critical tickets and ARR delta."""
    rows = []
    for (client, tier), g in df.groupby(["client_id", "client_tier"]):
        rows.append(
            {
                "client_id": client,
                "client_tier": tier,
                "events": int(g["event_count"].sum()),
                "avg_api_latency_ms": weighted_latency(g),
                "critical_tickets": int(g["critical_ticket_count"].sum()),
                "arr_delta_eur": round(float(g["pipeline_arr_delta_eur"].sum()), 2),
            }
        )
    out = pd.DataFrame(rows)
    total = out["events"].sum()
    out["share_pct"] = (out["events"] / total * 100).round(2)
    return out.sort_values(["events", "client_id"], ascending=[False, True]).head(n)


# ---------------------------------------------------------------------------- rendering


@st.cache_data(ttl=60, show_spinner=False)
def load_table() -> pd.DataFrame | None:
    return read_delta_table(TABLE)


def _layout(fig: go.Figure, y_title: str, height: int = 360) -> go.Figure:
    fig.update_layout(
        height=height,
        margin=dict(t=30, b=10),
        yaxis_title=y_title,
        legend=dict(orientation="h", y=1.12),
    )
    return fig


def render() -> None:
    st.subheader("CRM Client Engagement")
    df_all = load_table()
    if df_all is None:
        st.info("`gold_client_engagement` is not built yet.")
        return
    period = get_period()
    df = filter_by_period(df_all, "event_date", period)
    tiers = _tiers(df_all["client_tier"])
    picked = st.multiselect("Client tier", tiers, default=tiers, key="crm_tiers")
    df = df[df["client_tier"].isin(picked)]
    st.caption(f"{period[0]:%Y-%m-%d} – {period[1]:%Y-%m-%d} (sidebar period).")
    if df.empty:
        st.info("No CRM events for the selected period and tiers.")
        return

    k = kpis(df)
    c = st.columns(6)
    c[0].metric("Events", f"{k['events']:,}")
    c[1].metric("Clients", f"{k['clients']:,}")
    c[2].metric(
        f"{VIP_CLIENT} share",
        "–" if k["vip_share_pct"] is None else f"{k['vip_share_pct']:.1f}%",
        help=f"{k['vip_events']:,} of {k['events']:,} events in the selection.",
    )
    c[3].metric(
        "Avg API latency",
        "–" if k["avg_latency_ms"] is None else f"{k['avg_latency_ms']:,.0f} ms",
        help="Average over all api_call events (weighted by event count).",
    )
    c[4].metric("Critical tickets", f"{k['critical_tickets']:,}")
    c[5].metric("Pipeline ARR delta", f"€{k['arr_delta_eur']:,.0f}")

    st.markdown("#### Event volume by client tier and event type")
    volume = volume_by_tier_and_type(df)
    fig = go.Figure()
    for event_type in volume.columns:
        fig.add_bar(x=volume.index, y=volume[event_type], name=str(event_type))
    st.plotly_chart(_layout(fig.update_layout(barmode="stack"), "Events"), width="stretch")

    left, right = st.columns(2)
    with left:
        st.markdown(f"#### {VIP_CLIENT} traffic share per day")
        share = daily_vip_share(df)
        fig = go.Figure()
        fig.add_bar(
            x=share["event_date"],
            y=share["event_count"] - share["vip_events"],
            name="Other clients",
        )
        fig.add_bar(x=share["event_date"], y=share["vip_events"], name=VIP_CLIENT)
        fig.add_scatter(
            x=share["event_date"],
            y=share["vip_share_pct"],
            name="VIP share %",
            yaxis="y2",
            mode="lines+markers",
        )
        fig.update_layout(
            barmode="stack",
            yaxis2=dict(overlaying="y", side="right", range=[0, 100], title="Share %"),
        )
        st.plotly_chart(_layout(fig, "Events"), width="stretch")
    with right:
        st.markdown("#### Average API latency per day")
        latency = daily_latency_by_tier(df)
        fig = go.Figure()
        for tier in _tiers(latency["client_tier"]):
            rows = latency[latency["client_tier"] == tier]
            fig.add_scatter(
                x=rows["event_date"], y=rows["avg_api_latency_ms"], name=tier, mode="lines"
            )
        st.plotly_chart(_layout(fig, "ms"), width="stretch")

    st.markdown("#### Critical support tickets per day")
    critical = daily_critical_by_tier(df)
    if critical.empty:
        st.info("No support tickets in the selection.")
    else:
        fig = go.Figure()
        for tier in critical.columns:
            fig.add_bar(x=critical.index, y=critical[tier], name=str(tier))
        st.plotly_chart(_layout(fig.update_layout(barmode="stack"), "Tickets"), width="stretch")

    st.markdown("#### Most active clients")
    st.dataframe(
        top_clients(df),
        width="stretch",
        hide_index=True,
        column_config={
            "client_id": "Client",
            "client_tier": "Tier",
            "events": st.column_config.NumberColumn("Events", format="%d"),
            "share_pct": st.column_config.NumberColumn("Share of events", format="%.1f%%"),
            "avg_api_latency_ms": st.column_config.NumberColumn("Avg latency (ms)", format="%.0f"),
            "critical_tickets": st.column_config.NumberColumn("Critical tickets", format="%d"),
            "arr_delta_eur": st.column_config.NumberColumn("ARR delta", format="euro"),
        },
    )
