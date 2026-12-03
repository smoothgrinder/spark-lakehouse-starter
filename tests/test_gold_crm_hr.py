"""Unit & integration tests for Person 2 Gold marts (`client_engagement` & `hr_enps_analytics`)."""

from __future__ import annotations

import json
from datetime import date
from pathlib import Path

import pytest

from dq.run_gate import run_gold_gate
from spark_jobs.bronze.ingest_clients import ingest_clients
from spark_jobs.bronze.ingest_crm_surveys import ingest_crm_events, ingest_employee_surveys
from spark_jobs.bronze.ingest_hr import ingest_employees
from spark_jobs.bronze.ingest_reference import ingest_survey_questions
from spark_jobs.common.spark_session import join_path
from spark_jobs.gold.build_client_engagement import (
    GOLD_CLIENT_ENGAGEMENT_REQUIRED_COLUMNS,
    build_client_engagement,
)
from spark_jobs.gold.build_hr_enps_analytics import (
    GOLD_HR_ENPS_REQUIRED_COLUMNS,
    build_hr_enps_analytics,
)
from spark_jobs.silver.transform_clients import transform_clients
from spark_jobs.silver.transform_crm_events import transform_crm_events
from spark_jobs.silver.transform_employees_scd2 import transform_employees_scd2
from spark_jobs.silver.transform_surveys import run as run_surveys


def _write_csv(path: Path, header: str, rows: list[str]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text("\n".join([header, *rows]) + "\n", encoding="utf-8")


def _write_jsonl(path: Path, records: list[dict[str, object]]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text("\n".join(json.dumps(r) for r in records) + "\n", encoding="utf-8")


def test_gold_client_engagement_metrics_cutoff_idempotency_and_gate(spark, tmp_path: Path) -> None:
    landing = tmp_path / "landing"
    lakehouse = tmp_path / "lakehouse"

    _write_csv(
        landing / "clients" / "clients.csv",
        "client_id,client_name,tier",
        [
            "VIP_CORP_001,VIP Global Corp,Enterprise",
            "CLI_0002,Acme Corp,Gold",
        ],
    )
    ingest_clients(spark, "2026-01-01", str(landing), str(lakehouse))
    transform_clients(spark, "2026-01-01", str(lakehouse), run_id="cli-1")

    day1_events = [
        # Two API calls for VIP_CORP_001 -> avg_api_latency_ms = (100 + 200) / 2 = 150.0
        {
            "event_id": "E1",
            "client_id": "VIP_CORP_001",
            "event_type": "api_call",
            "timestamp": "2026-01-01T08:00:00Z",
            "payload": {"endpoint": "/v1/a", "status_code": 200, "latency_ms": 100, "region": "eu"},
        },
        {
            "event_id": "E2",
            "client_id": "VIP_CORP_001",
            "event_type": "api_call",
            "timestamp": "2026-01-01T09:00:00Z",
            "payload": {"endpoint": "/v1/b", "status_code": 200, "latency_ms": 200, "region": "eu"},
        },
        # Three support tickets for VIP_CORP_001: 2 critical + 1 low -> critical_ticket_count = 2
        {
            "event_id": "E3",
            "client_id": "VIP_CORP_001",
            "event_type": "support_ticket",
            "timestamp": "2026-01-01T10:00:00Z",
            "payload": {"ticket_id": "T1", "severity": "critical", "module": "api", "sla_hours": 4},
        },
        {
            "event_id": "E4",
            "client_id": "VIP_CORP_001",
            "event_type": "support_ticket",
            "timestamp": "2026-01-01T11:00:00Z",
            "payload": {"ticket_id": "T2", "severity": "critical", "module": "bi", "sla_hours": 4},
        },
        {
            "event_id": "E5",
            "client_id": "VIP_CORP_001",
            "event_type": "support_ticket",
            "timestamp": "2026-01-01T12:00:00Z",
            "payload": {"ticket_id": "T3", "severity": "low", "module": "ui", "sla_hours": 24},
        },
        # Two contract renewals for CLI_0002 -> pipeline_arr_delta_eur = 10000.25 + 5000.75 = 15001
        {
            "event_id": "E6",
            "client_id": "CLI_0002",
            "event_type": "contract_renewal",
            "timestamp": "2026-01-01T13:00:00Z",
            "payload": {
                "opportunity_id": "O1",
                "stage": "proposal",
                "arr_delta_eur": 10000.25,
                "probability": 0.6,
            },
        },
        {
            "event_id": "E7",
            "client_id": "CLI_0002",
            "event_type": "contract_renewal",
            "timestamp": "2026-01-01T14:00:00Z",
            "payload": {
                "opportunity_id": "O2",
                "stage": "closed_won",
                "arr_delta_eur": 5000.75,
                "probability": 1.0,
            },
        },
    ]
    day2_events = [
        {
            "event_id": "E8",
            "client_id": "VIP_CORP_001",
            "event_type": "page_view",
            "timestamp": "2026-01-02T08:00:00Z",
            "payload": {"path": "/home", "referrer": "direct", "duration_sec": 60, "device": "web"},
        }
    ]

    _write_jsonl(landing / "crm_events" / "date=2026-01-01" / "part-000.jsonl", day1_events)
    _write_jsonl(landing / "crm_events" / "date=2026-01-02" / "part-000.jsonl", day2_events)
    for bd in ("2026-01-01", "2026-01-02"):
        ingest_crm_events(spark, bd, str(landing), str(lakehouse))
        transform_crm_events(spark, bd, str(lakehouse), run_id=f"crm-{bd}")

    # Cutoff at 2026-01-01 excludes Day 2 events; run twice to prove idempotency.
    build_client_engagement(spark, "2026-01-01", str(lakehouse), run_id="g1")
    gold_d1 = build_client_engagement(spark, "2026-01-01", str(lakehouse), run_id="g2")

    assert set(GOLD_CLIENT_ENGAGEMENT_REQUIRED_COLUMNS).issubset(set(gold_d1.columns))
    assert gold_d1.count() == 3

    by_key = {
        (r["client_id"], r["client_tier"], r["event_type"], r["event_date"]): r.asDict()
        for r in gold_d1.collect()
    }
    api_row = by_key[("VIP_CORP_001", "Enterprise", "api_call", date(2026, 1, 1))]
    assert api_row["event_count"] == 2
    assert api_row["avg_api_latency_ms"] == pytest.approx(150.0)
    assert api_row["critical_ticket_count"] == 0
    assert api_row["pipeline_arr_delta_eur"] == pytest.approx(0.0)
    assert api_row["client_name"] == "VIP Global Corp"

    ticket_row = by_key[("VIP_CORP_001", "Enterprise", "support_ticket", date(2026, 1, 1))]
    assert ticket_row["event_count"] == 3
    assert ticket_row["avg_api_latency_ms"] is None
    assert ticket_row["critical_ticket_count"] == 2

    renewal_row = by_key[("CLI_0002", "Gold", "contract_renewal", date(2026, 1, 1))]
    assert renewal_row["event_count"] == 2
    assert renewal_row["avg_api_latency_ms"] is None
    assert renewal_row["pipeline_arr_delta_eur"] == pytest.approx(15001.0)

    # Cutoff at 2026-01-02 includes Day 2 row and passes centralized Gold DQ gate.
    gold_d2 = build_client_engagement(spark, "2026-01-02", str(lakehouse), run_id="g3")
    assert gold_d2.count() == 4

    gate_res = run_gold_gate(spark, "2026-01-02", lakehouse_root=str(lakehouse), run_id="gate-1")
    crm_gate = {
        r.check_name: r.status for r in gate_res if r.table_name == "gold_client_engagement"
    }
    assert crm_gate["gate_table_exists"] == "PASS"
    assert crm_gate["non_empty_partition"] == "PASS"
    assert crm_gate["unique_key_client_id_client_tier_event_type_event_date"] == "PASS"


def test_gold_hr_enps_analytics_scd2_drivers_attrition_and_empty_prewave(
    spark, tmp_path: Path
) -> None:
    landing = tmp_path / "landing"
    lakehouse = tmp_path / "lakehouse"

    # Seed full 10-question catalog
    questions = [
        {
            "question_id": "Q01",
            "dimension": "enps",
            "scale_min": 0,
            "scale_max": 10,
            "prompt_text": "eNPS",
        },
        {
            "question_id": "Q02",
            "dimension": "work_life_balance",
            "scale_min": 1,
            "scale_max": 5,
            "prompt_text": "WLB",
        },
        {
            "question_id": "Q03",
            "dimension": "compensation_fairness",
            "scale_min": 1,
            "scale_max": 5,
            "prompt_text": "Comp",
        },
        {
            "question_id": "Q04",
            "dimension": "manager_support",
            "scale_min": 1,
            "scale_max": 5,
            "prompt_text": "Mgr",
        },
        {
            "question_id": "Q05",
            "dimension": "career_growth",
            "scale_min": 1,
            "scale_max": 5,
            "prompt_text": "Growth",
        },
        {
            "question_id": "Q06",
            "dimension": "role_clarity",
            "scale_min": 1,
            "scale_max": 5,
            "prompt_text": "Clarity",
        },
        {
            "question_id": "Q07",
            "dimension": "team_collaboration",
            "scale_min": 1,
            "scale_max": 5,
            "prompt_text": "Team",
        },
        {
            "question_id": "Q08",
            "dimension": "tools_and_processes",
            "scale_min": 1,
            "scale_max": 5,
            "prompt_text": "Tools",
        },
        {
            "question_id": "Q09",
            "dimension": "leadership_vision",
            "scale_min": 1,
            "scale_max": 5,
            "prompt_text": "Vision",
        },
        {
            "question_id": "Q10",
            "dimension": "recognition",
            "scale_min": 1,
            "scale_max": 5,
            "prompt_text": "Recog",
        },
    ]
    (landing / "survey_questions").mkdir(parents=True)
    (landing / "survey_questions" / "survey_questions.json").write_text(
        json.dumps(questions), encoding="utf-8"
    )
    ingest_survey_questions(spark, "2026-01-01", str(landing), str(lakehouse))

    # Seed 4 employees in Engineering / Senior / Remote across 2026-01-01, 2026-01-09, 2026-02-20:
    # - On 2026-01-09 (Wave 1): all 4 active -> attrition 0.0
    # - On 2026-02-20 (Wave 2): EMP_0001 leaves voluntary, EMP_0002 leaves involuntary,
    #   EMP_0003 changes department to Data (verifying point-in-time SCD2 attribution!)
    emp_header = (
        "emp_id,full_name,department,role,seniority_level,hourly_rate_eur,hire_date,"
        "last_promotion_date,work_mode,distance_km,manager_id,is_active,termination_date,"
        "churn_type,snapshot_date"
    )
    day1_emps = [
        "EMP_0001,Alice,Engineering,Engineer,Senior,80.0,2022-01-01,2024-01-01,Remote,10.0,,true,,,2026-01-01",
        "EMP_0002,Bob,Engineering,Engineer,Senior,82.0,2022-01-01,2024-01-01,Remote,12.0,,true,,,2026-01-01",
        "EMP_0003,Carol,Engineering,Engineer,Senior,85.0,2022-01-01,2024-01-01,Remote,15.0,,true,,,2026-01-01",
        "EMP_0004,Dan,Engineering,Engineer,Senior,88.0,2022-01-01,2024-01-01,Remote,5.0,,true,,,2026-01-01",
    ]
    day9_emps = [r.replace("2026-01-01", "2026-01-09") for r in day1_emps]
    day_w2_emps = [
        "EMP_0001,Alice,Engineering,Engineer,Senior,80.0,2022-01-01,2024-01-01,Remote,10.0,,false,2026-02-15,voluntary,2026-02-20",
        "EMP_0002,Bob,Engineering,Engineer,Senior,82.0,2022-01-01,2024-01-01,Remote,12.0,,false,2026-02-18,involuntary,2026-02-20",
        (
            "EMP_0003,Carol,Data,Data Engineer,Senior,90.0,2022-01-01,2024-01-01,"
            "Remote,15.0,,true,,,2026-02-20"
        ),
        "EMP_0004,Dan,Engineering,Engineer,Senior,88.0,2022-01-01,2024-01-01,Remote,5.0,,true,,,2026-02-20",
    ]
    _write_csv(landing / "employees" / "date=2026-01-01" / "part-000.csv", emp_header, day1_emps)
    _write_csv(landing / "employees" / "date=2026-01-09" / "part-000.csv", emp_header, day9_emps)
    _write_csv(landing / "employees" / "date=2026-02-20" / "part-000.csv", emp_header, day_w2_emps)

    for bd in ("2026-01-01", "2026-01-09", "2026-02-20"):
        ingest_employees(spark, bd, str(landing), str(lakehouse))
    transform_employees_scd2(spark, "2026-02-20", str(lakehouse), run_id="emp-scd2")

    # Pre-wave date (2026-01-01): 0 surveys -> empty Gold table & Gold gate must both PASS
    ingest_employee_surveys(spark, "2026-01-01", str(landing), str(lakehouse))
    run_surveys(spark, "2026-01-01", str(lakehouse), run_id="srv-d1")
    empty_gold = build_hr_enps_analytics(spark, "2026-01-01", str(lakehouse), run_id="g-d1")
    assert empty_gold.count() == 0
    assert set(GOLD_HR_ENPS_REQUIRED_COLUMNS).issubset(set(empty_gold.columns))
    prewave_gate = run_gold_gate(
        spark, "2026-01-01", lakehouse_root=str(lakehouse), run_id="gate-d1"
    )
    hr_pre = {
        r.check_name: r.status for r in prewave_gate if r.table_name == "gold_hr_enps_analytics"
    }
    assert hr_pre["gate_table_exists"] == "PASS"
    assert "non_empty_partition" not in hr_pre

    def _answers(enps: int, q2: int, q3: int) -> list[dict[str, object]]:
        return [
            {
                "question_id": "Q01",
                "dimension": "enps",
                "numeric_score": enps,
                "written_answer": "ok",
            },
            {
                "question_id": "Q02",
                "dimension": "work_life_balance",
                "numeric_score": q2,
                "written_answer": "ok",
            },
            {
                "question_id": "Q03",
                "dimension": "compensation_fairness",
                "numeric_score": q3,
                "written_answer": "ok",
            },
            {
                "question_id": "Q04",
                "dimension": "manager_support",
                "numeric_score": 4,
                "written_answer": "ok",
            },
            {
                "question_id": "Q05",
                "dimension": "career_growth",
                "numeric_score": 3,
                "written_answer": "ok",
            },
            {
                "question_id": "Q06",
                "dimension": "role_clarity",
                "numeric_score": 4,
                "written_answer": "ok",
            },
            {
                "question_id": "Q07",
                "dimension": "team_collaboration",
                "numeric_score": 5,
                "written_answer": "ok",
            },
            {
                "question_id": "Q08",
                "dimension": "tools_and_processes",
                "numeric_score": 4,
                "written_answer": "ok",
            },
            {
                "question_id": "Q09",
                "dimension": "leadership_vision",
                "numeric_score": 3,
                "written_answer": "ok",
            },
            {
                "question_id": "Q10",
                "dimension": "recognition",
                "numeric_score": 4,
                "written_answer": "ok",
            },
        ]

    # Wave 1 (2026-01-09): 4 Engineering/Senior/Remote respondents ->
    # 1 Promoter (10), 1 Passive (8), 2 Detractors (4, 5) => eNPS = (1 - 2) / 4 * 100 = -25.0
    w1_surveys = [
        {
            "survey_id": "SRV-20260109-1-0001",
            "emp_id": "EMP_0001",
            "submitted_at": "2026-01-09T09:00:00Z",
            "enps_score": 10,
            "overall_comment": "Great",
            "answers": _answers(10, 5, 4),
        },
        {
            "survey_id": "SRV-20260109-1-0002",
            "emp_id": "EMP_0002",
            "submitted_at": "2026-01-09T10:00:00Z",
            "enps_score": 8,
            "overall_comment": "Good",
            "answers": _answers(8, 3, 4),
        },
        {
            "survey_id": "SRV-20260109-1-0003",
            "emp_id": "EMP_0003",
            "submitted_at": "2026-01-09T11:00:00Z",
            "enps_score": 4,
            "overall_comment": "Meh",
            "answers": _answers(4, 2, 2),
        },
        {
            "survey_id": "SRV-20260109-1-0004",
            "emp_id": "EMP_0004",
            "submitted_at": "2026-01-09T12:00:00Z",
            "enps_score": 5,
            "overall_comment": "Meh",
            "answers": _answers(5, 2, 2),
        },
    ]
    # Wave 2 (2026-02-20): EMP_0003 (now in Data!) submits Promoter (9) -> verifies SCD2 join
    w2_surveys = [
        {
            "survey_id": "SRV-20260220-2-0003",
            "emp_id": "EMP_0003",
            "submitted_at": "2026-02-20T09:00:00Z",
            "enps_score": 9,
            "overall_comment": "Much better in Data!",
            "answers": _answers(9, 5, 5),
        }
    ]

    _write_jsonl(landing / "employee_surveys" / "date=2026-01-09" / "part-000.jsonl", w1_surveys)
    _write_jsonl(landing / "employee_surveys" / "date=2026-02-20" / "part-000.jsonl", w2_surveys)
    for bd in ("2026-01-09", "2026-02-20"):
        ingest_employee_surveys(spark, bd, str(landing), str(lakehouse))
        run_surveys(spark, bd, str(lakehouse), run_id=f"srv-{bd}")

    # Build as of 2026-01-09 (Wave 1 only, 0 attrition yet)
    gold_w1 = build_hr_enps_analytics(spark, "2026-01-09", str(lakehouse), run_id="g-w1")
    assert gold_w1.count() == 1
    row_w1 = gold_w1.first().asDict()
    assert row_w1["department"] == "Engineering"
    assert row_w1["survey_wave"] == 1
    assert row_w1["respondent_count"] == 4
    assert row_w1["enps_score"] == pytest.approx(-25.0)
    assert row_w1["avg_work_life_balance"] == pytest.approx(3.0)  # (5+3+2+2)/4
    assert row_w1["avg_compensation_fairness"] == pytest.approx(3.0)  # (4+4+2+2)/4
    assert row_w1["avg_team_collaboration"] == pytest.approx(5.0)
    assert row_w1["voluntary_attrition_rate"] == pytest.approx(0.0)
    assert row_w1["involuntary_attrition_rate"] == pytest.approx(0.0)

    # Build as of 2026-02-20 twice (idempotency + Wave 2 SCD2 dept move + attrition rates)
    build_hr_enps_analytics(spark, "2026-02-20", str(lakehouse), run_id="g-w2-1")
    gold_w2 = build_hr_enps_analytics(spark, "2026-02-20", str(lakehouse), run_id="g-w2-2")
    assert gold_w2.count() == 2

    by_key = {
        (r["department"], r["seniority_level"], r["work_mode"], r["survey_wave"]): r.asDict()
        for r in gold_w2.collect()
    }
    # Engineering/Senior/Remote on 2026-02-20: 3 employees (1 vol, 1 invol, 1 active)
    eng_w1 = by_key[("Engineering", "Senior", "Remote", 1)]
    assert eng_w1["respondent_count"] == 4
    assert eng_w1["enps_score"] == pytest.approx(-25.0)
    assert eng_w1["segment_headcount"] == 3
    assert eng_w1["voluntary_attrition_rate"] == pytest.approx(1 / 3, rel=1e-3)
    assert eng_w1["involuntary_attrition_rate"] == pytest.approx(1 / 3, rel=1e-3)

    # Data/Senior/Remote Wave 2 has EMP_0003 (Promoter -> eNPS +100.0, 0 attrition)
    data_w2 = by_key[("Data", "Senior", "Remote", 2)]
    assert data_w2["respondent_count"] == 1
    assert data_w2["enps_score"] == pytest.approx(100.0)
    assert data_w2["avg_work_life_balance"] == pytest.approx(5.0)
    assert data_w2["voluntary_attrition_rate"] == pytest.approx(0.0)
    assert data_w2["involuntary_attrition_rate"] == pytest.approx(0.0)

    # Verify DQ audit records persisted for gold_hr_enps_analytics
    audit_rows = (
        spark.read.format("delta")
        .load(join_path(str(lakehouse), "dq", "dq_audit_results"))
        .filter(
            "layer = 'gold' AND table_name = 'gold_hr_enps_analytics' "
            "AND batch_date = DATE '2026-02-20'"
        )
        .collect()
    )
    audit_map = {r["check_name"]: r["status"] for r in audit_rows}
    assert audit_map["expected_schema_columns"] == "PASS"
    assert audit_map["enps_score_bounds"] == "PASS"
    assert audit_map["attrition_rate_bounds"] == "PASS"
    assert audit_map["unique_key_department_seniority_level_work_mode_survey_wave"] == "PASS"
