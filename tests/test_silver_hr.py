"""Tests for the HR Silver jobs: `silver_employees_scd2` and `silver_timesheets`.

Covered requirements (`docs/STUDENT_ASSIGNMENT.md` 4.2.B.1-2, 4.3, 4.4):
- true SCD2: change detection on the 6 tracked attributes only, A -> B -> A history,
  closed intervals, exactly one current version, no overlaps, unique (emp_id, valid_from);
- deterministic dedup of timesheets by `ts_id` (documented tie-breaker, order-independent),
  late duplicates across batches;
- quarantine with `dq_reasons` for NULL project, hours <= 0, hours > 24, post-termination;
- zero silent loss (source = valid + quarantined + deduplicated);
- idempotent re-runs (identical Silver, quarantine and audit rows), hard failure on a
  missing mandatory snapshot after auditing.
"""

from __future__ import annotations

from datetime import date, datetime
from pathlib import Path

import pytest
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from dq.checks import OPEN_END_DATE, check_scd2_no_overlaps, check_scd2_single_current
from dq.framework import DQGateFailedError
from spark_jobs.bronze.common import write_daily_partition
from spark_jobs.common.spark_session import join_path
from spark_jobs.silver import transform_employees_scd2 as scd2_job
from spark_jobs.silver import transform_timesheets as ts_job
from spark_jobs.silver.common import use_corrected_time_parser

D1, D2, D3 = "2026-01-05", "2026-01-06", "2026-01-07"

EMP_COLUMNS = (
    "emp_id",
    "full_name",
    "department",
    "role",
    "seniority_level",
    "hourly_rate_eur",
    "hire_date",
    "last_promotion_date",
    "work_mode",
    "distance_km",
    "manager_id",
    "is_active",
    "termination_date",
    "churn_type",
    "snapshot_date",
)
BASE = {
    "full_name": "Jane Doe",
    "department": "Data",
    "role": "Data Engineer",
    "seniority_level": "Senior",
    "hourly_rate_eur": "85.50",
    "hire_date": "2021-03-01",
    "last_promotion_date": "2024-01-15",
    "work_mode": "Hybrid",
    "distance_km": "12.0",
    "manager_id": "E0100",
    "is_active": "true",
    "termination_date": None,
    "churn_type": None,
}


@pytest.fixture(autouse=True)
def _corrected_time_parser(spark) -> None:
    use_corrected_time_parser(spark)


# ---------------------------------------------------------------------------
# Fixture builders (Bronze-shaped DataFrames)
# ---------------------------------------------------------------------------
def _emp(emp_id: str, day: str, batch: str | None = None, **overrides: str | None) -> dict:
    row = {**BASE, "emp_id": emp_id, "snapshot_date": day, **overrides}
    row["_batch_date"] = date.fromisoformat(batch or day)
    row["_source_file"] = f"file:/landing/employees/date={batch or day}/part-000.csv"
    return row


def _employees_df(spark: SparkSession, rows: list[dict]) -> DataFrame:
    schema = ", ".join(f"{c} string" for c in EMP_COLUMNS)
    schema += ", _batch_date date, _ingested_at timestamp, _source_file string"
    data = [
        (
            *[r.get(c) for c in EMP_COLUMNS],
            r["_batch_date"],
            datetime(2026, 1, 1, 6, 0),
            r["_source_file"],
        )
        for r in rows
    ]
    return spark.createDataFrame(data, schema)


def _ts(ts_id, emp_id, project_id, work_date, hours, batch) -> tuple:
    return (
        ts_id,
        emp_id,
        project_id,
        date.fromisoformat(work_date) if work_date else None,
        hours,
        date.fromisoformat(batch),
        datetime(2026, 1, 1, 6, 0),
        f"file:/landing/timesheets/date={batch}/part-000.parquet",
    )


TS_SCHEMA = (
    "ts_id string, emp_id string, project_id string, work_date date, hours double, "
    "_batch_date date, _ingested_at timestamp, _source_file string"
)


def _timesheets_df(spark: SparkSession, rows: list[tuple]) -> DataFrame:
    return spark.createDataFrame(rows, TS_SCHEMA)


def _scd2_from(spark: SparkSession, rows: list[dict], as_of: str) -> DataFrame:
    typed = scd2_job.type_snapshots(_employees_df(spark, rows))
    valid = typed.filter(F.size("dq_reasons") == 0).drop("dq_reasons", "_raw")
    return scd2_job.build_scd2(scd2_job.dedup_snapshots(valid), as_of)


# ---------------------------------------------------------------------------
# SCD2 logic (pure transformations)
# ---------------------------------------------------------------------------
def test_type_snapshots_quarantines_unparseable_values(spark) -> None:
    rows = [
        _emp("E1", D1, hire_date="01.03.2021"),  # EU date parses -> valid
        _emp("E2", D1, hourly_rate_eur="abc"),
        _emp("E3", D1, hourly_rate_eur="0"),
        _emp(None, D1),
        _emp("E5", D1, snapshot_date="not-a-date"),
        _emp("E6", D1, is_active="maybe", termination_date="31/31/2026"),
        _emp("E7", D1, termination_date="  "),  # blank -> NULL, not an error
    ]
    typed = scd2_job.type_snapshots(_employees_df(spark, rows))
    reasons = {r["emp_id"]: r["dq_reasons"] for r in typed.collect()}

    assert reasons["E1"] == []
    assert reasons["E2"] == ["invalid_hourly_rate_eur"]
    assert reasons["E3"] == ["invalid_hourly_rate_eur"]
    assert reasons[None] == ["missing_emp_id"]
    assert reasons["E5"] == ["invalid_snapshot_date"]
    assert reasons["E6"] == ["invalid_is_active", "invalid_termination_date"]
    assert reasons["E7"] == []
    e1 = typed.filter("emp_id = 'E1'").first()
    assert e1["hire_date"] == date(2021, 3, 1)
    assert e1["hourly_rate_eur"] == 85.5


def test_build_scd2_tracks_changes_with_closed_intervals(spark) -> None:
    days = ["2026-01-01", "2026-01-02", "2026-01-03", "2026-01-04", "2026-01-05", "2026-01-06"]
    rows = [
        _emp("E1", days[0]),
        _emp("E1", days[1], work_mode="Remote"),  # non-tracked change: no new version
        _emp("E1", days[2], hourly_rate_eur="90.0"),  # rate change -> version 2
        _emp("E1", days[3], hourly_rate_eur="90.00"),  # same value, other text -> no change
        _emp("E1", days[4]),  # back to 85.50 -> version 3 (A -> B -> A)
        _emp("E1", days[5]),
        _emp("E2", days[0], hire_date="2026-01-01"),
        _emp(
            "E2",
            days[3],
            is_active="false",
            termination_date="2026-01-04",
            churn_type="voluntary",
        ),
    ]
    scd2 = _scd2_from(spark, rows, days[5])
    e1 = scd2.filter("emp_id = 'E1'").orderBy("version_number").collect()

    assert [r["version_number"] for r in e1] == [1, 2, 3]
    assert [r["hourly_rate_eur"] for r in e1] == [85.5, 90.0, 85.5]
    # first version starts at hire_date (earlier than the first snapshot)
    assert e1[0]["valid_from"] == date(2021, 3, 1)
    assert e1[0]["valid_to"] == date(2026, 1, 2)  # closed interval: day before next version
    assert e1[0]["work_mode"] == "Hybrid"  # type-1 attributes from the version's first snapshot
    assert (e1[1]["valid_from"], e1[1]["valid_to"]) == (date(2026, 1, 3), date(2026, 1, 4))
    assert (e1[2]["valid_from"], e1[2]["valid_to"]) == (date(2026, 1, 5), OPEN_END_DATE)
    assert [r["is_current"] for r in e1] == [False, False, True]
    assert e1[2]["last_snapshot_date"] == date(2026, 1, 6)

    e2 = scd2.filter("emp_id = 'E2'").orderBy("version_number").collect()
    assert len(e2) == 2
    assert e2[1]["is_active"] is False
    assert e2[1]["termination_date"] == date(2026, 1, 4)
    assert e2[1]["churn_type"] == "voluntary"

    ctx = {"run_id": "t", "batch_date": days[5]}
    assert check_scd2_no_overlaps(scd2, **ctx).status == "PASS"
    assert check_scd2_single_current(scd2, **ctx).status == "PASS"


def test_scd2_dedup_is_deterministic_across_redeliveries(spark) -> None:
    rows = [
        _emp("E1", D1),
        # the same snapshot day delivered again in a later batch with another rate:
        _emp("E1", D1, batch=D2, hourly_rate_eur="99"),
    ]
    forward = _scd2_from(spark, rows, D2).collect()
    backward = _scd2_from(spark, list(reversed(rows)), D2).collect()
    assert len(forward) == 1
    assert forward[0]["hourly_rate_eur"] == 85.5  # earliest delivery wins
    assert [r.asDict() for r in forward] == [r.asDict() for r in backward]


# ---------------------------------------------------------------------------
# Timesheets logic (pure transformations)
# ---------------------------------------------------------------------------
def _terminations(spark: SparkSession) -> DataFrame:
    return spark.createDataFrame(
        [("E1", None), ("E2", date(2026, 1, 7))], "emp_id string, termination_date date"
    )


def _ts_rows() -> list[tuple]:
    return [
        _ts("TS1", "E1", "PRJ_1", D2, 8.0, D2),
        _ts("TS1", "E1", "PRJ_1", D2, 7.5, D2),  # near duplicate: lowest valid hours wins
        _ts("TS2", "E1", "PRJ_1", D2, 25.0, D2),  # invalid version ...
        _ts("TS2", "E1", "PRJ_1", D2, 6.0, D2),  # ... loses against the valid one
        _ts("TS3", "E1", None, D2, 4.0, D2),
        _ts("TS3", "E1", None, D2, 4.0, D2),  # exact duplicate, both invalid
        _ts("TS4", "E1", "PRJ_1", D2, 0.0, D2),
        _ts("TS5", "E2", "PRJ_1", D2, 3.0, D2),  # D2 < termination 2026-01-07 -> valid
        _ts("TS6", "E2", "PRJ_1", D3, 3.0, D2),  # on termination day -> zombie
        _ts("TS7", "E1", "PRJ_1", D2, 2.0, D2),  # already delivered in an earlier batch
        _ts(None, "E1", "PRJ_1", D2, 1.0, D2),
        _ts("TS8", "E1", None, D2, -1.0, D2),  # several reasons at once
    ]


def test_split_timesheets_tie_breaker_quarantine_and_reconciliation(spark) -> None:
    earlier = spark.createDataFrame([("TS7",)], "ts_id string")
    split = ts_job.split_timesheets(
        _timesheets_df(spark, _ts_rows()), _terminations(spark), earlier
    )
    valid = {r["ts_id"]: r for r in split.valid.collect()}
    quarantine = {r["ts_id"]: r["dq_reasons"] for r in split.quarantine.collect()}

    assert set(valid) == {"TS1", "TS2", "TS5"}
    assert valid["TS1"]["hours"] == 7.5
    assert valid["TS2"]["hours"] == 6.0
    assert quarantine == {
        "TS3": ["missing_project_id"],
        "TS4": ["non_positive_hours"],
        "TS6": ["post_termination"],
        None: ["missing_ts_id"],
        "TS8": ["missing_project_id", "non_positive_hours"],
    }
    assert split.source_count == 12
    assert split.late_duplicates == 1
    assert split.in_batch_duplicates == 3
    assert split.source_count == len(valid) + len(quarantine) + split.deduplicated


def test_split_timesheets_is_independent_of_input_order(spark) -> None:
    def _valid(rows: list[tuple]) -> list[dict]:
        split = ts_job.split_timesheets(_timesheets_df(spark, rows), _terminations(spark))
        return [r.asDict() for r in split.valid.orderBy("ts_id").collect()]

    assert _valid(_ts_rows()) == _valid(list(reversed(_ts_rows())))


# ---------------------------------------------------------------------------
# End-to-end on Delta (idempotency, audit, gate)
# ---------------------------------------------------------------------------
def _write_bronze(df: DataFrame, root: Path, table: str, day: str) -> None:
    write_daily_partition(
        df.filter(F.col("_batch_date") == F.to_date(F.lit(day))),
        join_path(str(root), "bronze", table),
        day,
    )


def _seed_bronze(spark: SparkSession, root: Path) -> None:
    emp_rows = []
    for day in (D1, D2, D3):
        emp_rows.append(_emp("E1", day, hourly_rate_eur="85.50" if day == D1 else "90.00"))
        terminated = day == D3
        emp_rows.append(
            _emp(
                "E2",
                day,
                is_active="false" if terminated else "true",
                termination_date=D3 if terminated else None,
                churn_type="voluntary" if terminated else None,
            )
        )
    emp_rows.append(_emp("E3", D3, hourly_rate_eur="n/a"))  # quarantined snapshot row
    employees = _employees_df(spark, emp_rows)

    timesheets = _timesheets_df(
        spark,
        [
            _ts("A1", "E1", "PRJ_1", D1, 8.0, D1),
            _ts("A1", "E1", "PRJ_1", D1, 8.0, D1),
            _ts("A2", "E2", None, D1, 8.0, D1),
            _ts("B1", "E1", "PRJ_1", D2, 7.0, D2),
            _ts("A1", "E1", "PRJ_1", D1, 8.0, D2),  # late duplicate of D1
            _ts("C1", "E2", "PRJ_1", D3, 5.0, D3),  # zombie (termination D3)
            _ts("C2", "E1", "PRJ_1", D3, 30.0, D3),
            _ts("C3", "E1", "PRJ_1", D3, 6.0, D3),
        ],
    )
    for day in (D1, D2, D3):
        _write_bronze(employees, root, "employees", day)
        _write_bronze(timesheets, root, "timesheets", day)


def _run_day(spark: SparkSession, root: Path, day: str) -> tuple[dict, dict]:
    emp = scd2_job.run(spark, day, lakehouse_root=str(root), run_id=f"test-{day}")
    ts = ts_job.run(spark, day, lakehouse_root=str(root), run_id=f"test-{day}")
    return emp, ts


def _load(spark: SparkSession, root: Path, *parts: str) -> DataFrame:
    return spark.read.format("delta").load(join_path(str(root), *parts))


def _snapshot(df: DataFrame, drop: tuple[str, ...]) -> list[tuple]:
    return sorted(tuple(r) for r in df.drop(*drop).collect())


def test_hr_silver_end_to_end_idempotent(spark, tmp_path: Path) -> None:
    root = tmp_path / "lakehouse"
    _seed_bronze(spark, root)
    for day in (D1, D2):
        _run_day(spark, root, day)
    emp_counts, ts_counts = _run_day(spark, root, D3)

    assert emp_counts == {
        "snapshot_rows": 3,
        "quarantined": 1,
        "deduplicated": 0,
        "employees": 2,
        "versions": 4,
    }
    assert ts_counts == {
        "source": 3,
        "valid": 1,
        "quarantined": 2,
        "dedup_in_batch": 0,
        "dedup_late": 0,
    }

    scd2 = _load(spark, root, "silver", "silver_employees_scd2")
    current = {r["emp_id"]: r for r in scd2.filter("is_current").collect()}
    assert current["E2"]["termination_date"] == date.fromisoformat(D3)
    assert current["E1"]["hourly_rate_eur"] == 90.0

    silver_ts = _load(spark, root, "silver", "silver_timesheets")
    assert sorted(r["ts_id"] for r in silver_ts.collect()) == ["A1", "B1", "C3"]
    quarantine = {
        r["ts_id"]: r["dq_reasons"]
        for r in _load(spark, root, "silver_quarantine", "timesheets").collect()
    }
    assert quarantine == {
        "A2": ["missing_project_id"],
        "C1": ["post_termination"],
        "C2": ["hours_over_24"],
    }
    emp_q = _load(spark, root, "silver_quarantine", "employees").collect()
    assert [(r["emp_id"], r["dq_reasons"], r["_raw"]["hourly_rate_eur"]) for r in emp_q] == [
        ("E3", ["invalid_hourly_rate_eur"], "n/a")
    ]

    audit = _load(spark, root, "dq", "dq_audit_results").filter("layer = 'silver'")
    by_check = {
        (r["batch_date"].isoformat(), r["table_name"], r["check_name"]): r for r in audit.collect()
    }
    d2_late = by_check[(D2, "silver_timesheets", "reconciliation_no_silent_loss")]
    assert (d2_late["status"], d2_late["failed_count"]) == ("PASS", 0)
    assert by_check[(D3, "silver_timesheets", "zombie_timesheets")]["status"] == "WARN"
    assert by_check[(D3, "silver_timesheets", "quarantine_ratio_le_8pct")]["status"] == "WARN"
    assert by_check[(D3, "silver_employees_scd2", "scd2_no_overlaps")]["status"] == "PASS"
    assert by_check[(D3, "silver_employees_scd2", "unique_emp_id_valid_from")]["status"] == "PASS"
    assert audit.filter("status = 'FAIL'").count() == 0

    # Re-run D2 and D3: identical Silver, quarantine and audit (no duplicate rows).
    before = (
        _snapshot(_load(spark, root, "silver", "silver_timesheets"), ("_silver_updated_at",)),
        _snapshot(scd2, ("_silver_updated_at",)),
        _snapshot(_load(spark, root, "silver_quarantine", "timesheets"), ("_quarantined_at",)),
        audit.count(),
    )
    _run_day(spark, root, D2)
    _run_day(spark, root, D3)
    after = (
        _snapshot(_load(spark, root, "silver", "silver_timesheets"), ("_silver_updated_at",)),
        _snapshot(_load(spark, root, "silver", "silver_employees_scd2"), ("_silver_updated_at",)),
        _snapshot(_load(spark, root, "silver_quarantine", "timesheets"), ("_quarantined_at",)),
        _load(spark, root, "dq", "dq_audit_results").filter("layer = 'silver'").count(),
    )
    assert before == after


def test_missing_employee_snapshot_fails_hard_after_audit(spark, tmp_path: Path) -> None:
    root = tmp_path / "lakehouse"
    _write_bronze(_employees_df(spark, [_emp("E1", D1)]), root, "employees", D1)

    with pytest.raises(DQGateFailedError, match="non_empty_partition"):
        scd2_job.run(spark, D2, lakehouse_root=str(root), run_id="test-missing")

    audit = _load(spark, root, "dq", "dq_audit_results")
    failed = audit.filter("status = 'FAIL'").select("check_name").collect()
    assert [r["check_name"] for r in failed] == ["non_empty_partition"]


def test_timesheets_require_employees_scd2(spark, tmp_path: Path) -> None:
    root = tmp_path / "lakehouse"
    with pytest.raises(RuntimeError, match="transform_employees_scd2"):
        ts_job.run(spark, D1, lakehouse_root=str(root))
