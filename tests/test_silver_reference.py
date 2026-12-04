"""Unit tests for the `silver_projects` job (`spark_jobs/silver/transform_reference.py`)."""

from __future__ import annotations

from pathlib import Path

from pyspark.sql import SparkSession

from spark_jobs.bronze.ingest_reference import PROJECTS_RAW_SCHEMA
from spark_jobs.common.bronze_io import add_metadata
from spark_jobs.silver import transform_reference

D1 = "2026-01-01"


def _seed(spark: SparkSession, lake: Path, with_clients: bool = True) -> None:
    rows = [
        ("PRJ_0001", "CLI_0001", 10000.0, "Active"),  # valid
        (" PRJ_0002 ", "CLI_0002", 20000.0, "Completed"),  # valid after trim
        ("PRJ_0003", "CLI_0001", 5000.0, "Planned"),  # duplicate id, lower budget
        ("PRJ_0003", "CLI_0001", 7000.0, "Planned"),  # duplicate id, kept
        (None, "CLI_0001", 1000.0, "Active"),  # missing project_id
        ("PRJ_0005", "", 1000.0, "Active"),  # missing client_id
        ("PRJ_0006", "CLI_0001", 1000.0, "Cancelled"),  # invalid status
        ("PRJ_0007", "CLI_0001", -5.0, "Active"),  # invalid budget
        ("PRJ_0008", "CLI_9999", 1000.0, "OnHold"),  # unknown client
    ]
    bronze = add_metadata(spark.createDataFrame(rows, PROJECTS_RAW_SCHEMA), D1)
    bronze.write.format("delta").mode("overwrite").save(str(lake / "bronze" / "projects"))
    if with_clients:
        clients = spark.createDataFrame([("CLI_0001",), ("CLI_0002",)], "client_id string")
        clients.write.format("delta").mode("overwrite").save(
            str(lake / "silver" / "silver_clients")
        )


def test_projects_valid_quarantine_and_idempotent(spark: SparkSession, tmp_path: Path) -> None:
    lake = tmp_path / "lake"
    _seed(spark, lake)

    transform_reference.run(spark, D1, str(lake), run_id="t1")
    silver, quarantine = transform_reference.run(spark, D1, str(lake), run_id="t2")  # re-run

    valid = {r["project_id"]: r for r in silver.collect()}
    assert sorted(valid) == ["PRJ_0001", "PRJ_0002", "PRJ_0003"]
    assert valid["PRJ_0003"]["budget_eur"] == 7000.0
    assert valid["PRJ_0003"]["_duplicate_count"] == 2

    reasons = {(r["project_id"] or "<null>"): r["dq_reasons"] for r in quarantine.collect()}
    assert reasons == {
        "<null>": ["missing_project_id"],
        "PRJ_0005": ["missing_client_id"],
        "PRJ_0006": ["invalid_status"],
        "PRJ_0007": ["invalid_budget"],
        "PRJ_0008": ["unknown_client"],
    }

    audit = spark.read.format("delta").load(str(lake / "dq" / "dq_audit_results"))
    status = {
        r["check_name"]: r["status"]
        for r in audit.filter("table_name = 'silver_projects'").collect()
    }
    assert status["unique_project_id"] == "PASS"
    assert status["row_reconciliation"] == "PASS"
    assert status["quarantine_ratio"] == "WARN"  # 5 of 9 rows
    assert status["quarantine_unknown_client"] == "WARN"


def test_projects_without_silver_clients_skips_fk_check(
    spark: SparkSession, tmp_path: Path
) -> None:
    lake = tmp_path / "lake"
    _seed(spark, lake, with_clients=False)

    silver, quarantine = transform_reference.run(spark, D1, str(lake), run_id="t3")

    assert "PRJ_0008" in {r["project_id"] for r in silver.collect()}
    assert quarantine.count() == 4
