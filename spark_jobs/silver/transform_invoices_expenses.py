"""Silver job: `bronze/invoices` + `bronze/expenses` -> `silver_invoices` + `silver_expenses`.

Processes one `_batch_date` at a time and replaces only that partition (idempotent).
Run `transform_fx_rates.py` (and `transform_reference.py` for `silver_projects`) first for the
same `batch_date`.

`silver_invoices`
1. Deduplicate by `inv_id` (none in the dev data, kept as a guard). Tie-breaker: latest
   `_ingested_at`, then lowest `amount`, then `issued_at`/`paid_at`.
2. Parse `issued_at`/`paid_at` (ISO `yyyy-MM-dd` or European `dd.MM.yyyy`, chosen by regex, never
   guessed) into `issued_date`/`paid_date`. The raw strings are kept. `paid_at = NULL` = unpaid.
3. Orphans: `project_id`s missing from `silver_projects` (found via `left_anti`) are quarantined.
4. Negative `amount` is a valid credit note: `is_credit_note = amount < 0`. `amount_eur` is the
   signed EUR value at the `issued_date` rate; `net_amount_eur` is the same signed value, so
   summing it nets credit notes against revenue.

`silver_expenses`
1. Deduplicate by `exp_id`. Tie-breaker: lowest `amount`, then latest `_ingested_at`, then
   `department`/`category`/`currency`. Profiling (`docs/FINANCE_PROFILING.md`) showed duplicates
   never cross daily files, only `amount` differs between copies, and in all 4,620 near-duplicate
   groups the original (first row in the file) has the lowest `amount`, so this rule keeps the
   original deterministically. `_duplicate_count` records how many raw rows shared the `exp_id`.
2. `expense_date` is cast to DATE, `amount_eur` at the `expense_date` rate.

FX: `silver_fx_rates_daily` rows with `currency_to = 'EUR'`, joined on date and currency;
EUR rows use rate 1.0 (`fx_rate_to_eur`). `amount_eur` is rounded to cents.

Invalid rows go to `silver_quarantine/{invoices,expenses}` with `dq_reasons: array<string>`.
Audit (ERROR): non-null and unique id, zero NULL `amount_eur` in valid rows, row reconciliation
(valid + quarantined = deduplicated input). WARN: quarantine ratio, expense duplicate rate,
count per quarantine reason.

Reference: `docs/STUDENT_ASSIGNMENT.md` (Sections 3.4, 3.5, 4.2.B.4-5) and `docs/SANITY_CHECKS.md`.
"""

from __future__ import annotations

import argparse
import uuid

from delta.tables import DeltaTable
from pyspark.sql import Column, DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from dq.checks import check_quarantine_ratio, check_zero_null_eur
from dq.framework import DQCheckResult, check_not_null, enforce_dq_gate, write_audit_results
from spark_jobs.common.bronze_io import write_daily
from spark_jobs.common.spark_session import get_lakehouse_root, get_spark_session, join_path
from spark_jobs.silver.hr_dq import make_result, ratio_result

INVOICES_TABLE = "silver_invoices"
EXPENSES_TABLE = "silver_expenses"
QUARANTINE_RATIO_MAX = 0.08
DUPLICATE_RATIO_MAX = 0.10
CURRENCIES = ("EUR", "USD", "CZK")
CATEGORIES = (
    "Cloud Infrastructure",
    "Software Licenses",
    "Travel & Lodging",
    "Training",
    "Hardware",
    "Office & Events",
    "Subcontractors",
)
ISO_DATE = r"^\d{4}-\d{2}-\d{2}$"
EU_DATE = r"^\d{2}\.\d{2}\.\d{4}$"

INVOICE_REASONS = (
    "missing_inv_id",
    "missing_client_id",
    "missing_project_id",
    "orphan_project_id",
    "missing_amount",
    "unknown_currency",
    "unparsable_issued_at",
    "unparsable_paid_at",
    "paid_before_issued",
)
EXPENSE_REASONS = (
    "missing_exp_id",
    "missing_department",
    "unknown_category",
    "missing_amount",
    "amount_non_positive",
    "unknown_currency",
    "unparsable_expense_date",
)
INVOICE_COLUMNS = (
    "inv_id",
    "client_id",
    "project_id",
    "amount",
    "currency",
    "issued_at",
    "paid_at",
    "issued_date",
    "paid_date",
    "is_paid",
    "is_credit_note",
    "fx_rate_to_eur",
    "amount_eur",
    "net_amount_eur",
    "_duplicate_count",
    "_batch_date",
    "_source_file",
    "_ingested_at",
)
EXPENSE_COLUMNS = (
    "exp_id",
    "department",
    "category",
    "amount",
    "currency",
    "expense_date",
    "fx_rate_to_eur",
    "amount_eur",
    "_duplicate_count",
    "_batch_date",
    "_source_file",
    "_ingested_at",
)


def parse_mixed_date(column: str) -> Column:
    """ISO or `dd.MM.yyyy` string -> DATE; anything else -> NULL."""
    raw = F.trim(F.col(column))
    return F.when(raw.rlike(ISO_DATE), F.to_date(raw, "yyyy-MM-dd")).when(
        raw.rlike(EU_DATE), F.to_date(raw, "dd.MM.yyyy")
    )


def deduplicate(df: DataFrame, key: str, order: list[Column]) -> DataFrame:
    """One row per `key` (rows with a NULL key are all kept, for quarantine)."""
    ranked = df.withColumn("_rn", F.row_number().over(Window.partitionBy(key).orderBy(*order)))
    ranked = ranked.withColumn(
        "_duplicate_count",
        F.when(F.col(key).isNull(), F.lit(1)).otherwise(
            F.count(F.lit(1)).over(Window.partitionBy(key))
        ),
    )
    return ranked.filter(F.col(key).isNull() | (F.col("_rn") == 1)).drop("_rn")


def with_amount_eur(df: DataFrame, fx_daily: DataFrame, date_column: str) -> DataFrame:
    """Add `fx_rate_to_eur` and `amount_eur` (EUR = 1.0; NULL when no rate exists)."""
    to_eur = fx_daily.filter(F.col("currency_to") == "EUR").select(
        F.col("rate_date").alias("_fx_date"),
        F.col("currency_from").alias("_fx_currency"),
        F.col("rate").alias("_fx_rate"),
    )
    joined = df.join(
        F.broadcast(to_eur),
        (F.col(date_column) == F.col("_fx_date")) & (F.col("currency") == F.col("_fx_currency")),
        "left",
    )
    return (
        joined.withColumn(
            "fx_rate_to_eur",
            F.when(F.col("currency") == "EUR", F.lit(1.0)).otherwise(F.col("_fx_rate")),
        )
        .withColumn("amount_eur", F.round(F.col("amount") * F.col("fx_rate_to_eur"), 2))
        .drop("_fx_date", "_fx_currency", "_fx_rate")
    )


def _reasons(*rules: tuple[Column, str]) -> Column:
    return F.filter(
        F.array(*(F.when(cond, F.lit(name)) for cond, name in rules)), lambda r: r.isNotNull()
    )


def evaluate_invoices(
    bronze_day: DataFrame, project_ids: DataFrame, fx_daily: DataFrame
) -> DataFrame:
    dedup = deduplicate(
        bronze_day,
        "inv_id",
        [
            F.col("_ingested_at").desc(),
            F.col("amount").asc_nulls_last(),
            F.col("issued_at").asc_nulls_last(),
            F.col("paid_at").asc_nulls_last(),
        ],
    ).withColumn("currency", F.upper(F.trim("currency")))

    orphan_ids = (
        dedup.select("project_id")
        .filter(F.col("project_id").isNotNull())
        .distinct()
        .join(project_ids, "project_id", "left_anti")
        .withColumn("_is_orphan", F.lit(True))
    )
    parsed = (
        dedup.join(F.broadcast(orphan_ids), "project_id", "left")
        .withColumn("issued_date", parse_mixed_date("issued_at"))
        .withColumn("paid_date", parse_mixed_date("paid_at"))
        .withColumn("is_paid", F.col("paid_date").isNotNull())
        .withColumn("is_credit_note", F.col("amount") < 0)
    )
    converted = with_amount_eur(parsed, fx_daily, "issued_date").withColumn(
        "net_amount_eur", F.col("amount_eur")
    )
    reasons = _reasons(
        (F.col("inv_id").isNull(), "missing_inv_id"),
        (F.col("client_id").isNull(), "missing_client_id"),
        (F.col("project_id").isNull(), "missing_project_id"),
        (F.coalesce(F.col("_is_orphan"), F.lit(False)), "orphan_project_id"),
        (F.col("amount").isNull(), "missing_amount"),
        (~F.coalesce(F.col("currency").isin(*CURRENCIES), F.lit(False)), "unknown_currency"),
        (F.col("issued_date").isNull(), "unparsable_issued_at"),
        (F.col("paid_at").isNotNull() & F.col("paid_date").isNull(), "unparsable_paid_at"),
        (F.col("paid_date") < F.col("issued_date"), "paid_before_issued"),
    )
    return converted.withColumn("dq_reasons", reasons).select(*INVOICE_COLUMNS, "dq_reasons")


def evaluate_expenses(bronze_day: DataFrame, fx_daily: DataFrame) -> DataFrame:
    dedup = deduplicate(
        bronze_day,
        "exp_id",
        [
            F.col("amount").asc_nulls_last(),
            F.col("_ingested_at").desc(),
            F.col("department").asc_nulls_last(),
            F.col("category").asc_nulls_last(),
            F.col("currency").asc_nulls_last(),
        ],
    )
    parsed = dedup.withColumn("currency", F.upper(F.trim("currency"))).withColumn(
        "expense_date", F.to_date(F.trim("expense_date"), "yyyy-MM-dd")
    )
    converted = with_amount_eur(parsed, fx_daily, "expense_date")
    reasons = _reasons(
        (F.col("exp_id").isNull(), "missing_exp_id"),
        (F.col("department").isNull(), "missing_department"),
        (~F.coalesce(F.col("category").isin(*CATEGORIES), F.lit(False)), "unknown_category"),
        (F.col("amount").isNull(), "missing_amount"),
        (F.col("amount") <= 0, "amount_non_positive"),
        (~F.coalesce(F.col("currency").isin(*CURRENCIES), F.lit(False)), "unknown_currency"),
        (F.col("expense_date").isNull(), "unparsable_expense_date"),
    )
    return converted.withColumn("dq_reasons", reasons).select(*EXPENSE_COLUMNS, "dq_reasons")


def table_checks(
    *,
    table_name: str,
    key: str,
    reasons: tuple[str, ...],
    bronze_day: DataFrame,
    valid_df: DataFrame,
    quarantine_df: DataFrame,
    batch_date: str,
    run_id: str,
) -> list[DQCheckResult]:
    scope = {"run_id": run_id, "batch_date": batch_date, "table_name": table_name}
    bronze_count = bronze_day.count()
    expected_kept = (
        bronze_day.filter(F.col(key).isNotNull()).select(key).distinct().count()
        + bronze_day.filter(F.col(key).isNull()).count()
    )
    valid_count = valid_df.count()
    quarantine_count = quarantine_df.count()
    kept = valid_count + quarantine_count
    reason_counts = {
        r["reason"]: r["n"]
        for r in quarantine_df.select(F.explode("dq_reasons").alias("reason"))
        .groupBy("reason")
        .agg(F.count(F.lit(1)).alias("n"))
        .collect()
    }
    duplicates_removed = bronze_count - kept
    results = [
        check_not_null(valid_df, key, **scope, layer="silver"),
        make_result(
            **scope,
            check_name=f"unique_{key}",
            severity="ERROR",
            failed_count=valid_count - valid_df.select(key).distinct().count(),
            total_count=valid_count,
        ),
        check_zero_null_eur(valid_df, "amount_eur", **scope, layer="silver"),
        make_result(
            **scope,
            check_name="row_reconciliation",
            severity="ERROR",
            failed_count=abs(kept - expected_kept),
            total_count=bronze_count,
        ),
        check_quarantine_ratio(
            valid_count, quarantine_count, max_ratio=QUARANTINE_RATIO_MAX, **scope
        ),
        ratio_result(
            **scope,
            check_name="duplicate_rate",
            failed_count=duplicates_removed,
            total_count=bronze_count,
            max_ratio=DUPLICATE_RATIO_MAX,
        ),
    ]
    results += [
        make_result(
            **scope,
            check_name=f"quarantine_{reason}",
            severity="WARN",
            failed_count=reason_counts.get(reason, 0),
            total_count=kept,
        )
        for reason in reasons
    ]
    return results


def _read_bronze_day(spark: SparkSession, path: str, batch_date: str) -> DataFrame | None:
    if not DeltaTable.isDeltaTable(spark, path):
        return None
    df = (
        spark.read.format("delta")
        .load(path)
        .filter(F.col("_batch_date") == F.to_date(F.lit(batch_date)))
    )
    return df if df.limit(1).count() > 0 else None


def _project_ids(spark: SparkSession, lakehouse: str) -> DataFrame:
    """Known project ids from `silver_projects`; falls back to `bronze/projects` if absent."""
    path = join_path(lakehouse, "silver", "silver_projects")
    if not DeltaTable.isDeltaTable(spark, path):
        print("[silver_invoices] silver_projects not found, using bronze/projects")
        path = join_path(lakehouse, "bronze", "projects")
    return spark.read.format("delta").load(path).select("project_id").distinct()


def _process(
    *,
    evaluated: DataFrame,
    silver_path: str,
    quarantine_path: str,
    batch_date: str,
    run_id: str,
) -> tuple[DataFrame, DataFrame]:
    evaluated = (
        evaluated.withColumn("_run_id", F.lit(run_id))
        .withColumn("_silver_updated_at", F.current_timestamp())
        .cache()
    )
    valid_df = evaluated.filter(F.size("dq_reasons") == 0).drop("dq_reasons")
    quarantine_df = evaluated.filter(F.size("dq_reasons") > 0)
    write_daily(valid_df, silver_path, batch_date)
    write_daily(quarantine_df, quarantine_path, batch_date)
    return valid_df, quarantine_df


def run(
    spark: SparkSession,
    batch_date: str,
    lakehouse_root: str | None = None,
    run_id: str | None = None,
) -> dict[str, tuple[DataFrame, DataFrame]]:
    """Build `silver_invoices` and `silver_expenses` for `batch_date`.

    Returns {table: (valid_df, quarantine_df)} for the tables that had Bronze rows.
    """
    lakehouse = get_lakehouse_root(lakehouse_root)
    resolved_run_id = run_id or f"manual-{batch_date}-{uuid.uuid4().hex[:8]}"
    audit_path = join_path(lakehouse, "dq", "dq_audit_results")
    fx_daily = (
        spark.read.format("delta")
        .load(join_path(lakehouse, "silver", "silver_fx_rates_daily"))
        .filter(F.col("rate_date") <= F.to_date(F.lit(batch_date)))
        .select("rate_date", "currency_from", "currency_to", "rate")
    )

    jobs = {
        INVOICES_TABLE: ("invoices", "inv_id", INVOICE_REASONS),
        EXPENSES_TABLE: ("expenses", "exp_id", EXPENSE_REASONS),
    }
    outputs: dict[str, tuple[DataFrame, DataFrame]] = {}
    results: list[DQCheckResult] = []
    for table_name, (source, key, reasons) in jobs.items():
        bronze_day = _read_bronze_day(spark, join_path(lakehouse, "bronze", source), batch_date)
        if bronze_day is None:
            print(f"[{table_name}] no Bronze rows for {batch_date}, skipping")
            continue
        if table_name == INVOICES_TABLE:
            evaluated = evaluate_invoices(bronze_day, _project_ids(spark, lakehouse), fx_daily)
        else:
            evaluated = evaluate_expenses(bronze_day, fx_daily)
        valid_df, quarantine_df = _process(
            evaluated=evaluated,
            silver_path=join_path(lakehouse, "silver", table_name),
            quarantine_path=join_path(lakehouse, "silver_quarantine", source),
            batch_date=batch_date,
            run_id=resolved_run_id,
        )
        outputs[table_name] = (valid_df, quarantine_df)
        results += table_checks(
            table_name=table_name,
            key=key,
            reasons=reasons,
            bronze_day=bronze_day,
            valid_df=valid_df,
            quarantine_df=quarantine_df,
            batch_date=batch_date,
            run_id=resolved_run_id,
        )

    write_audit_results(spark, results, audit_path)
    enforce_dq_gate(results)
    return outputs


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Build silver_invoices and silver_expenses.")
    parser.add_argument("--batch-date", required=True, help="Logical batch date (YYYY-MM-DD).")
    parser.add_argument("--lakehouse-root", default=None, help="Override Lakehouse root path.")
    parser.add_argument("--run-id", default=None, help="Orchestrator run identifier.")
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    spark = get_spark_session("silver-transform-invoices-expenses")
    try:
        outputs = run(spark, args.batch_date, args.lakehouse_root, args.run_id)
        if INVOICES_TABLE in outputs:
            valid, quarantined = outputs[INVOICES_TABLE]
            print(
                f"Silver invoices batch_date={args.batch_date}: valid={valid.count()}, "
                f"quarantined={quarantined.count()}, "
                f"credit_notes={valid.filter('is_credit_note').count()}, "
                f"unpaid={valid.filter('NOT is_paid').count()}, "
                f"eu_dates={valid.filter(F.col('issued_at').rlike(EU_DATE)).count()}"
            )
        if EXPENSES_TABLE in outputs:
            valid, quarantined = outputs[EXPENSES_TABLE]
            print(
                f"Silver expenses batch_date={args.batch_date}: valid={valid.count()}, "
                f"quarantined={quarantined.count()}"
            )
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
