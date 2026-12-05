"""Bronze ingestion for `crm_events` and `employee_surveys` (daily JSONL batches).

- `crm_events/date=<batch_date>/part-000.jsonl` -> `bronze/crm_events`: the polymorphic
  nested `payload` object is kept as raw JSON text (parsed per `event_type` in Silver).
- `employee_surveys/date=<batch_date>/part-000.jsonl` -> `bronze/employee_surveys`: the
  nested `answers` array is kept as raw JSON text. Surveys arrive only on pulse-wave
  days, so a missing partition is allowed (logged as PASS with 0 rows).

Both tables also keep the full raw line in `_raw_record`.
See `spark_jobs/bronze/common.py` for the shared Bronze contract.
"""

from __future__ import annotations

from pyspark.sql import SparkSession

from spark_jobs.bronze.common import (
    BronzeDataset,
    ingest_datasets,
    jsonl_reader,
    parse_bronze_args,
    run_bronze_cli,
)

CRM_EVENTS = BronzeDataset(
    name="crm_events",
    reader=jsonl_reader(("event_id", "client_id", "event_type", "timestamp", "payload")),
    required_columns=("event_id", "client_id", "event_type", "timestamp", "payload"),
    key_columns=("event_id",),
)
EMPLOYEE_SURVEYS = BronzeDataset(
    name="employee_surveys",
    reader=jsonl_reader(
        ("survey_id", "emp_id", "submitted_at", "enps_score", "overall_comment", "answers")
    ),
    required_columns=(
        "survey_id",
        "emp_id",
        "submitted_at",
        "enps_score",
        "overall_comment",
        "answers",
    ),
    key_columns=("survey_id",),
    optional=True,
)
DATASETS = (CRM_EVENTS, EMPLOYEE_SURVEYS)


def run(
    spark: SparkSession,
    batch_date: str,
    landing_root: str | None = None,
    lakehouse_root: str | None = None,
    run_id: str | None = None,
) -> dict[str, int]:
    """Ingest all datasets of this job for `batch_date`; returns rows written per table."""
    return ingest_datasets(
        spark,
        DATASETS,
        batch_date,
        landing_root=landing_root,
        lakehouse_root=lakehouse_root,
        run_id=run_id,
    )


def main() -> None:
    run_bronze_cli(
        "bronze-ingest-crm-surveys",
        DATASETS,
        parse_bronze_args("Ingest crm_events & employee_surveys into Bronze Delta."),
    )


if __name__ == "__main__":
    main()
