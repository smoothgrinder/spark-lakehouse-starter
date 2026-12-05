"""Bronze ingestion for the full-load reference datasets `projects` and `survey_questions`.

- `projects/projects.csv` (CSV, full load) -> `bronze/projects`
- `survey_questions/survey_questions.json` (one JSON array of 10 questions)
  -> `bronze/survey_questions`

Full loads overwrite the Delta table on every run (idempotent; older snapshots stay
available through Delta time travel). All business columns are kept as raw strings.
See `spark_jobs/bronze/common.py` for the shared Bronze contract.
"""

from __future__ import annotations

from pyspark.sql import SparkSession

from spark_jobs.bronze.common import (
    BronzeDataset,
    ingest_datasets,
    json_array_reader,
    parse_bronze_args,
    read_csv_raw,
    run_bronze_cli,
)

PROJECTS = BronzeDataset(
    name="projects",
    reader=read_csv_raw,
    required_columns=("project_id", "client_id", "budget_eur", "status"),
    key_columns=("project_id",),
    full_load_file="projects.csv",
)
SURVEY_QUESTIONS = BronzeDataset(
    name="survey_questions",
    reader=json_array_reader(("question_id", "dimension", "scale_min", "scale_max", "prompt_text")),
    required_columns=("question_id", "dimension", "scale_min", "scale_max", "prompt_text"),
    key_columns=("question_id",),
    full_load_file="survey_questions.json",
)
DATASETS = (PROJECTS, SURVEY_QUESTIONS)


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
        "bronze-ingest-reference",
        DATASETS,
        parse_bronze_args("Ingest projects & survey_questions into Bronze Delta."),
    )


if __name__ == "__main__":
    main()
