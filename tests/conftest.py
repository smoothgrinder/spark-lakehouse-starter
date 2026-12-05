"""Pytest fixtures for local PySpark & Delta Lake unit tests."""

from __future__ import annotations

from collections.abc import Iterator

import pytest
from pyspark.sql import SparkSession

from spark_jobs.common.spark_session import get_spark_session


@pytest.fixture(scope="session")
def spark() -> Iterator[SparkSession]:
    """Provide a local Delta-enabled SparkSession shared across the test session.

    The whole suite (~90 tests) runs in ONE JVM. With the default 1 GB driver heap the
    memory-heavy tests (e.g. the chunked Silver finance backfill) starved the executor
    ("Failed to allocate a page"), the heartbeats timed out and the SparkContext died,
    which then failed every later test. 3 GB is well within a GitHub runner (16 GB).
    """
    session = get_spark_session(
        app_name="test-clients-pipeline",
        master="local[2]",
        shuffle_partitions=2,
        extra_conf={
            "spark.ui.enabled": "false",
            "spark.eventLog.enabled": "false",
            "spark.sql.warehouse.dir": "/tmp/spark-warehouse-tests",
            "spark.driver.memory": "3g",
        },
    )
    yield session
    session.stop()


@pytest.fixture(autouse=True)
def _free_spark_cache() -> Iterator[None]:
    """Drop cached DataFrames after every test so one test cannot starve the next ones.

    Uses the active session only (never starts Spark), so pure-Python tests stay Spark-free.
    """
    yield
    session = SparkSession.getActiveSession()
    if session is not None:
        session.catalog.clearCache()
