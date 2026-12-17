"""CRM dashboard tab: calculations and a full render (no Spark needed).

Skipped in the Spark image (no pandas / Streamlit); runs natively and in CI.
"""

from __future__ import annotations

from datetime import date
from pathlib import Path

import pytest

pd = pytest.importorskip("pandas")
pytest.importorskip("streamlit")
pytest.importorskip("plotly")

from streamlit.testing.v1 import AppTest  # noqa: E402

from reporting.views import crm  # noqa: E402

APP_FILE = str(Path(__file__).resolve().parents[1] / "reporting" / "app.py")
D1, D2 = date(2026, 1, 5), date(2026, 1, 6)


def engagement_rows() -> pd.DataFrame:
    cols = [
        "client_id",
        "client_tier",
        "event_type",
        "event_date",
        "event_count",
        "avg_api_latency_ms",
        "critical_ticket_count",
        "pipeline_arr_delta_eur",
    ]
    rows = [
        ("VIP_CORP_001", "Enterprise", "api_call", D1, 3, 100.0, 0, 0.0),
        ("VIP_CORP_001", "Enterprise", "support_ticket", D1, 2, None, 1, 0.0),
        ("VIP_CORP_001", "Enterprise", "api_call", D2, 1, 300.0, 0, 0.0),
        ("CLI_0002", "Silver", "api_call", D1, 1, 500.0, 0, 0.0),
        ("CLI_0002", "Silver", "contract_renewal", D2, 2, None, 0, 750.5),
        ("CLI_0003", "Standard", "support_ticket", D2, 1, None, 1, 0.0),
    ]
    return pd.DataFrame(rows, columns=cols)


def test_kpis_weight_latency_by_event_count() -> None:
    k = crm.kpis(engagement_rows())
    assert k["events"] == 10
    assert k["vip_events"] == 6
    assert k["vip_share_pct"] == 60.0
    # (3*100 + 1*300 + 1*500) / 5 events, not the plain mean of the 3 row averages (300).
    assert k["avg_latency_ms"] == 220.0
    assert k["critical_tickets"] == 2
    assert k["arr_delta_eur"] == 750.5


def test_volume_by_tier_in_business_order() -> None:
    volume = crm.volume_by_tier_and_type(engagement_rows())
    assert list(volume.index) == ["Enterprise", "Silver", "Standard"]
    assert volume.loc["Enterprise", "api_call"] == 4
    assert volume.loc["Silver", "support_ticket"] == 0


def test_daily_vip_share() -> None:
    share = crm.daily_vip_share(engagement_rows()).set_index("event_date")
    assert share.loc[D1, "vip_share_pct"] == round(5 / 6 * 100, 2)
    assert share.loc[D2, "vip_events"] == 1
    assert share["event_count"].sum() == 10


def test_daily_latency_and_critical_by_tier() -> None:
    latency = crm.daily_latency_by_tier(engagement_rows())
    ent_d1 = latency[(latency["event_date"] == D1) & (latency["client_tier"] == "Enterprise")]
    assert ent_d1["avg_api_latency_ms"].item() == 100.0
    critical = crm.daily_critical_by_tier(engagement_rows())
    assert critical.loc[D1, "Enterprise"] == 1
    assert critical.loc[D2, "Standard"] == 1


def test_top_clients() -> None:
    top = crm.top_clients(engagement_rows())
    assert top["client_id"].tolist() == ["VIP_CORP_001", "CLI_0002", "CLI_0003"]
    assert top.iloc[0]["share_pct"] == 60.0
    assert top.iloc[1]["avg_api_latency_ms"] == 500.0


def test_crm_tab_renders(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    monkeypatch.setenv("LAKEHOUSE_ROOT", str(tmp_path))
    monkeypatch.setattr(crm, "load_table", engagement_rows)
    at = AppTest.from_file(APP_FILE, default_timeout=60)
    at.run()
    assert not at.exception, [e.value for e in at.exception]
    tab = next(t for t in at.tabs if t.label.startswith("3. CRM"))
    assert not tab.error
    metrics = {m.label: m.value for m in tab.metric}
    assert metrics["Events"] == "10"
    assert metrics["VIP_CORP_001 share"] == "60.0%"
    assert metrics["Avg API latency"] == "220 ms"
