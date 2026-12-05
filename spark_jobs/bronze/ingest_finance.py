"""Bronze ingestion for the Finance domain: `fx_rates`, `invoices`, `expenses`.

- `fx_rates/date=<batch_date>/part-000.json` (JSON array, 6 currency pairs, **weekdays only**)
  -> `bronze/fx_rates`. A missing Saturday/Sunday partition is expected: the job succeeds,
  writes nothing and logs a PASS `non_empty_partition` check. A missing weekday fails.
- `invoices/date=<batch_date>/part-000.jsonl` -> `bronze/invoices`: `issued_at` / `paid_at`
  keep the raw ISO and `DD.MM.YYYY` strings; negative amounts (credit notes) are kept.
- `expenses/date=<batch_date>/part-000.csv` -> `bronze/expenses`.

See `spark_jobs/bronze/common.py` for the shared Bronze contract.
"""

from __future__ import annotations

from pyspark.sql import SparkSession

from spark_jobs.bronze.common import (
    BronzeDataset,
    ingest_datasets,
    json_array_reader,
    jsonl_reader,
    parse_bronze_args,
    read_csv_raw,
    run_bronze_cli,
)

FX_RATES = BronzeDataset(
    name="fx_rates",
    reader=json_array_reader(("rate_date", "currency_from", "currency_to", "rate")),
    required_columns=("rate_date", "currency_from", "currency_to", "rate"),
    key_columns=("rate_date", "currency_from", "currency_to"),
    weekdays_only=True,
)
INVOICES = BronzeDataset(
    name="invoices",
    reader=jsonl_reader(
        ("inv_id", "client_id", "project_id", "amount", "currency", "issued_at", "paid_at")
    ),
    required_columns=(
        "inv_id",
        "client_id",
        "project_id",
        "amount",
        "currency",
        "issued_at",
        "paid_at",
    ),
    key_columns=("inv_id",),
)
EXPENSES = BronzeDataset(
    name="expenses",
    reader=read_csv_raw,
    required_columns=("exp_id", "department", "category", "amount", "currency", "expense_date"),
    key_columns=("exp_id",),
)
DATASETS = (FX_RATES, INVOICES, EXPENSES)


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
        "bronze-ingest-finance",
        DATASETS,
        parse_bronze_args("Ingest fx_rates, invoices & expenses into Bronze Delta."),
    )


if __name__ == "__main__":
    main()
