"""Unit tests for the HR & eNPS dashboard tab (skipped where the reporting stack is missing)."""

from __future__ import annotations

import pytest

pd = pytest.importorskip("pandas")
pytest.importorskip("plotly")
pytest.importorskip("streamlit")
pytest.importorskip("reporting")

from reporting.views import hr  # noqa: E402


def _row(department: str, respondents: int, promoters: int, detractors: int, q02: float | None):
    row = dict.fromkeys(hr.COUNTS, 0) | dict.fromkeys(hr.DRIVERS, None)
    row |= {"department": department, "seniority_level": "Mid", "work_mode": "Remote"}
    row |= {"survey_wave": 1, "respondent_count": respondents, "promoter_count": promoters}
    row |= {"detractor_count": detractors, "avg_q02": q02, "headcount": respondents * 2}
    return row | {"voluntary_leavers": 1}


@pytest.fixture()
def mart() -> pd.DataFrame:
    return pd.DataFrame([_row("Data", 9, 0, 9, 2.0), _row("Data", 1, 1, 0, 5.0)])


def test_rollup_uses_counts_not_average_of_scores(mart):
    total = hr.rollup(mart, "department").iloc[0]
    assert total["enps"] == pytest.approx(-80.0)  # averaging -100 and +100 would give 0
    assert total["voluntary_rate"] == pytest.approx(10.0)


def test_driver_averages_are_weighted_and_skip_missing(mart):
    averages = hr.driver_averages(mart)
    assert averages.to_dict() == {"Work-life balance": pytest.approx(2.3)}


def test_empty_base_gives_nan():
    out = hr.rollup(pd.DataFrame([_row("Data", 0, 0, 0, None)]), "department").iloc[0]
    assert pd.isna(out["enps"]) and pd.isna(out["voluntary_rate"])


def test_compa_buckets():
    features = pd.DataFrame(
        {"compa_ratio": [0.8, 0.9, 1.0, 1.1], "churned_within_quarter": [1, 0, 1, 0]}
    )
    out = hr.compa_buckets(features)
    assert out["employees"].tolist() == [1, 2, 1]
    assert out["churn_rate"].tolist() == [100.0, 50.0, 0.0]


def test_render_without_tables(tmp_path, monkeypatch):
    from streamlit.testing.v1 import AppTest

    monkeypatch.setenv("LAKEHOUSE_ROOT", str(tmp_path))
    app = AppTest.from_string("from reporting.views import hr\nhr.render()").run(timeout=30)
    assert not app.exception
    assert "not built yet" in app.info[0].value
