"""Silver job (Role B): `silver_projects`, `silver_invoices`, `silver_expenses` + quarantine.

FX is NOT built here: `silver/silver_fx_rates_daily` (from `transform_fx_rates.py`, run just
before this job; the DAG enforces the order) is used as an input only.

Processing of one `batch_date` D (documented in `docs/architecture.md`, Sections 2, 4 and 6):

1. `silver_projects` (dimension): rebuilt from the `bronze/projects` full load and
   overwritten. Typed `budget_eur`; rows without `project_id` or with a non-numeric budget go
   to `silver_quarantine/projects`. It is the reference for the invoice orphan check.
2. `silver_invoices` (daily fact, Bronze partition `_batch_date = D` only):
   - `issued_at` / `paid_at` arrive as ISO `yyyy-MM-dd` **or** European `dd.MM.yyyy`
     strings; both are parsed into `issued_date` / `paid_date` (raw strings kept as
     `issued_at_raw` / `paid_at_raw`).
   - Orphans: `project_id` not in `silver_projects` (`left_anti`) -> quarantine with
     `orphan_project_id`.
   - Credit notes (`amount < 0`, `is_credit_note = true`) and unpaid invoices
     (`paid_date IS NULL`, `is_paid = false`) are VALID and kept.
   - `amount_eur = amount * fx_rate`; `net_amount_eur` is the same signed amount, so
     `SUM(net_amount_eur)` = invoiced revenue + credit notes (credit notes are negative).
3. `silver_expenses` (daily fact): exact and near duplicates removed by `exp_id`,
   `amount_eur` via the FX table on `expense_date`.

FX lookup: the `X -> EUR` rate of the business date (`issued_date` / `expense_date`); if only
`EUR -> X` exists that day, its inverse. If the spine has no rate for that date (e.g. a date
before the first FX delivery), the rate of the delivery day D is used (`fx_rate_date` says
which). EUR rows use 1.0. If no rate exists at all, the row is quarantined with
`missing_fx_rate`, so `amount_eur` is never NULL in Silver.

Duplicates (Section 4 of `docs/architecture.md`):
- Late duplicates: an `inv_id` / `exp_id` already delivered in an earlier Bronze partition
  (< D) is not processed again (first delivery wins), same rule as `silver_timesheets`.
- Inside the batch (`Window.partitionBy(key)`): a row that passes all rules wins over an
  invalid one; then invoices: newest ingestion, `_raw_record`; expenses: the higher `amount`
  (conservative cost), then `currency`, `expense_date`, `category`, `department`. Every key is
  row content, so re-runs pick the same row. Rows with a NULL key are not deduplicated; they
  go to quarantine one by one.

Idempotency: both facts and their quarantine replace only their `_batch_date = D` partition.
DQ: one audit call per table; `reconciliation`: source = valid + quarantined + deduplicated.
"""

from __future__ import annotations

from dataclasses import dataclass

from delta.tables import DeltaTable
from pyspark.sql import Column, DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from dq.checks import (
    check_accepted_values,
    check_duplicate_rate,
    check_non_empty_partition,
    check_quarantine_ratio,
    check_ratio_threshold,
    check_reconciliation,
    check_unique_key,
    check_zero_null_eur,
)
from dq.framework import DQCheckResult, check_not_null, enforce_dq_gate, write_audit_results
from spark_jobs.bronze.common import audit_path_for, validate_batch_date
from spark_jobs.common.spark_session import get_lakehouse_root
from spark_jobs.silver.common import (
    bronze_path,
    clean_str,
    collect_reasons,
    default_run_id,
    parse_date,
    parse_double,
    parse_silver_args,
    quarantine_path,
    read_bronze_partition,
    run_silver_cli,
    silver_path,
    unparseable,
    use_corrected_time_parser,
    write_daily_partition,
    write_full_table,
    write_quarantine,
)

FX_TABLE = "silver_fx_rates_daily"
PROJECTS_TABLE = "silver_projects"
INVOICES_TABLE = "silver_invoices"
EXPENSES_TABLE = "silver_expenses"

VALID_CURRENCIES = ("EUR", "USD", "CZK")
VALID_PROJECT_STATUSES = ("Planned", "Active", "Completed", "OnHold")
VALID_EXPENSE_CATEGORIES = (
    "Cloud Infrastructure",
    "Software Licenses",
    "Travel & Lodging",
    "Training",
    "Hardware",
    "Office & Events",
    "Subcontractors",
)
MAX_ORPHAN_RATIO = 0.02  # soft check: orphan invoices > 2 % of the batch -> WARN


@dataclass(frozen=True)
class SilverSplit:
    """One evaluated batch: valid rows, quarantined rows and the reconciliation counts."""

    valid: DataFrame
    quarantine: DataFrame
    source_count: int
    in_batch_duplicates: int = 0
    late_duplicates: int = 0

    @property
    def deduplicated(self) -> int:
        return self.in_batch_duplicates + self.late_duplicates


# ---------------------------------------------------------------------------
# Generic helpers (pure DataFrame logic, unit-testable without Delta)
# ---------------------------------------------------------------------------
def _drop_late_duplicates(df: DataFrame, key: str, earlier_keys: DataFrame | None) -> DataFrame:
    """Remove rows whose key was already delivered in an earlier batch (first delivery wins)."""
    if earlier_keys is None:
        return df
    earlier = earlier_keys.select(F.col(key).alias("_earlier_key")).distinct()
    return df.join(earlier, F.col(key) == F.col("_earlier_key"), "left_anti")


def _dedup_in_batch(df: DataFrame, key: str, order: list[Column]) -> DataFrame:
    """Keep one row per non-NULL `key` (valid rows first, then `order`); NULL keys stay."""
    window = Window.partitionBy(key).orderBy(
        (F.size("dq_reasons") == 0).desc(),  # a valid version beats an invalid one
        *order,
    )
    keyed = (
        df.filter(F.col(key).isNotNull())
        .withColumn("_rn", F.row_number().over(window))
        .filter(F.col("_rn") == 1)
        .drop("_rn")
    )
    return keyed.unionByName(df.filter(F.col(key).isNull()))


def _split(kept: DataFrame) -> tuple[DataFrame, DataFrame]:
    """Split evaluated rows into (valid, quarantine) by `dq_reasons`."""
    valid = kept.filter(F.size("dq_reasons") == 0).drop("dq_reasons")
    quarantine = kept.filter(F.size("dq_reasons") > 0)
    return valid, quarantine


# ---------------------------------------------------------------------------
# FX conversion (reads silver_fx_rates_daily; never builds it)
# ---------------------------------------------------------------------------
def rates_to_eur(fx_daily: DataFrame) -> DataFrame:
    """`(rate_date, currency, rate_to_eur)` from `silver_fx_rates_daily`.

    Uses the direct pair `X -> EUR`; if a day only has `EUR -> X`, its inverse is used.
    """
    direct = fx_daily.filter(F.col("currency_to") == "EUR").select(
        "rate_date", F.col("currency_from").alias("currency"), F.col("rate").alias("_direct")
    )
    inverse = fx_daily.filter((F.col("currency_from") == "EUR") & (F.col("rate") > 0)).select(
        "rate_date", F.col("currency_to").alias("currency"), (1 / F.col("rate")).alias("_inverse")
    )
    return (
        direct.join(inverse, ["rate_date", "currency"], "full_outer")
        .select("rate_date", "currency", F.coalesce("_direct", "_inverse").alias("rate_to_eur"))
        .filter((F.col("currency") != "EUR") & F.col("rate_to_eur").isNotNull())
    )


def with_eur_amount(df: DataFrame, rates: DataFrame, date_column: str) -> DataFrame:
    """Add `fx_rate`, `fx_rate_date`, `amount_eur` (EUR = 1.0; fallback: rate of `_batch_date`)."""
    on_date = rates.select(
        F.col("rate_date").alias("_d1"),
        F.col("currency").alias("_c1"),
        F.col("rate_to_eur").alias("_rate_on_date"),
    )
    on_batch = rates.select(
        F.col("rate_date").alias("_d2"),
        F.col("currency").alias("_c2"),
        F.col("rate_to_eur").alias("_rate_on_batch"),
    )
    joined = df.join(
        F.broadcast(on_date),
        (F.col("currency") == F.col("_c1")) & (F.col(date_column) == F.col("_d1")),
        "left",
    ).join(
        F.broadcast(on_batch),
        (F.col("currency") == F.col("_c2")) & (F.col("_batch_date") == F.col("_d2")),
        "left",
    )
    is_eur = F.col("currency") == "EUR"
    has_date_rate = F.col("_rate_on_date").isNotNull()
    return (
        joined.withColumn(
            "fx_rate",
            F.when(is_eur, F.lit(1.0))
            .when(has_date_rate, F.col("_rate_on_date"))
            .otherwise(F.col("_rate_on_batch")),
        )
        .withColumn(
            "fx_rate_date",
            F.when(is_eur | has_date_rate, F.col(date_column)).when(
                F.col("_rate_on_batch").isNotNull(), F.col("_batch_date")
            ),
        )
        .withColumn("amount_eur", F.col("amount") * F.col("fx_rate"))
        .drop("_d1", "_c1", "_rate_on_date", "_d2", "_c2", "_rate_on_batch")
    )


def _fx_rules(date_column: str) -> list[tuple[Column, str]]:
    valid_currency = F.col("currency").isin(*VALID_CURRENCIES)
    return [
        (F.col("currency").isNull() | ~valid_currency, "invalid_currency"),
        (
            valid_currency
            & F.col("amount").isNotNull()
            & F.col(date_column).isNotNull()
            & F.col("fx_rate").isNull(),
            "missing_fx_rate",
        ),
    ]


# ---------------------------------------------------------------------------
# silver_projects
# ---------------------------------------------------------------------------
def build_silver_projects(bronze_projects: DataFrame) -> SilverSplit:
    """Type and validate the `projects` full load (one row per `project_id`)."""
    source_count = bronze_projects.count()
    typed = bronze_projects.select(
        clean_str("project_id").alias("project_id"),
        clean_str("client_id").alias("client_id"),
        parse_double("budget_eur").alias("budget_eur"),
        clean_str("status").alias("status"),
        F.col("budget_eur").alias("budget_eur_raw"),
        "_batch_date",
        "_ingested_at",
        "_source_file",
    )
    evaluated = typed.withColumn(
        "dq_reasons",
        collect_reasons(
            (F.col("project_id").isNull(), "missing_project_id"),
            (unparseable("budget_eur_raw", F.col("budget_eur")), "invalid_budget_eur"),
        ),
    )
    kept = _dedup_in_batch(
        evaluated, "project_id", [F.col("_ingested_at").desc(), F.col("_source_file").asc()]
    ).cache()
    valid, quarantine = _split(kept)
    return SilverSplit(
        valid.drop("budget_eur_raw"),
        quarantine,
        source_count,
        in_batch_duplicates=source_count - kept.count(),
    )


# ---------------------------------------------------------------------------
# silver_invoices
# ---------------------------------------------------------------------------
def type_invoices(bronze_batch: DataFrame) -> DataFrame:
    raw_record = (
        F.col("_raw_record")
        if "_raw_record" in bronze_batch.columns
        else F.lit(None).cast("string")
    )
    return bronze_batch.select(
        clean_str("inv_id").alias("inv_id"),
        clean_str("client_id").alias("client_id"),
        clean_str("project_id").alias("project_id"),
        parse_double("amount").alias("amount"),
        F.upper(clean_str("currency")).alias("currency"),
        parse_date("issued_at").alias("issued_date"),
        parse_date("paid_at").alias("paid_date"),
        clean_str("amount").alias("amount_raw"),
        clean_str("issued_at").alias("issued_at_raw"),
        clean_str("paid_at").alias("paid_at_raw"),
        "_batch_date",
        "_ingested_at",
        "_source_file",
        raw_record.alias("_raw_record"),
    )


def build_silver_invoices(
    bronze_batch: DataFrame,
    silver_projects: DataFrame,
    fx_daily: DataFrame,
    earlier_inv_ids: DataFrame | None = None,
) -> SilverSplit:
    """Evaluate one invoice batch: dates, FX, orphans, credit notes, duplicates."""
    use_corrected_time_parser(bronze_batch.sparkSession)
    typed = type_invoices(bronze_batch)
    source_count = typed.count()
    fresh = _drop_late_duplicates(typed, "inv_id", earlier_inv_ids).cache()
    late_duplicates = source_count - fresh.count()

    known = silver_projects.select(F.col("project_id").alias("_known_project")).distinct()
    enriched = fresh.join(
        F.broadcast(known), F.col("project_id") == F.col("_known_project"), "left"
    )
    enriched = with_eur_amount(enriched, rates_to_eur(fx_daily), "issued_date")
    evaluated = enriched.withColumn(
        "dq_reasons",
        collect_reasons(
            (F.col("inv_id").isNull(), "missing_inv_id"),
            (F.col("amount").isNull(), "invalid_amount"),
            (F.col("issued_date").isNull(), "invalid_issued_at"),
            (unparseable("paid_at_raw", F.col("paid_date")), "invalid_paid_at"),
            (F.col("project_id").isNull(), "missing_project_id"),
            (
                F.col("project_id").isNotNull() & F.col("_known_project").isNull(),
                "orphan_project_id",
            ),
            *_fx_rules("issued_date"),
        ),
    ).drop("_known_project")

    kept = _dedup_in_batch(
        evaluated,
        "inv_id",
        [
            F.col("_ingested_at").desc(),
            F.col("_raw_record").asc_nulls_last(),
            F.col("_source_file").asc(),
        ],
    ).cache()
    valid, quarantine = _split(kept)
    silver = valid.select(
        "inv_id",
        "client_id",
        "project_id",
        "currency",
        "amount",
        "fx_rate",
        "fx_rate_date",
        "amount_eur",
        F.col("amount_eur").alias("net_amount_eur"),
        (F.col("amount") < 0).alias("is_credit_note"),
        "issued_date",
        "paid_date",
        F.col("paid_date").isNotNull().alias("is_paid"),
        "issued_at_raw",
        "paid_at_raw",
        "_batch_date",
        "_source_file",
    )
    return SilverSplit(
        silver,
        quarantine,
        source_count,
        in_batch_duplicates=source_count - late_duplicates - kept.count(),
        late_duplicates=late_duplicates,
    )


# ---------------------------------------------------------------------------
# silver_expenses
# ---------------------------------------------------------------------------
def type_expenses(bronze_batch: DataFrame) -> DataFrame:
    return bronze_batch.select(
        clean_str("exp_id").alias("exp_id"),
        clean_str("department").alias("department"),
        clean_str("category").alias("category"),
        parse_double("amount").alias("amount"),
        F.upper(clean_str("currency")).alias("currency"),
        parse_date("expense_date").alias("expense_date"),
        clean_str("amount").alias("amount_raw"),
        clean_str("expense_date").alias("expense_date_raw"),
        "_batch_date",
        "_ingested_at",
        "_source_file",
    )


def build_silver_expenses(
    bronze_batch: DataFrame,
    fx_daily: DataFrame,
    earlier_exp_ids: DataFrame | None = None,
) -> SilverSplit:
    """Evaluate one expense batch: exact/near-duplicate removal by `exp_id` and FX to EUR."""
    use_corrected_time_parser(bronze_batch.sparkSession)
    typed = type_expenses(bronze_batch)
    source_count = typed.count()
    fresh = _drop_late_duplicates(typed, "exp_id", earlier_exp_ids).cache()
    late_duplicates = source_count - fresh.count()

    enriched = with_eur_amount(fresh, rates_to_eur(fx_daily), "expense_date")
    evaluated = enriched.withColumn(
        "dq_reasons",
        collect_reasons(
            (F.col("exp_id").isNull(), "missing_exp_id"),
            (F.col("amount").isNull(), "invalid_amount"),
            (F.col("expense_date").isNull(), "invalid_expense_date"),
            *_fx_rules("expense_date"),
        ),
    )
    kept = _dedup_in_batch(
        evaluated,
        "exp_id",
        [
            F.col("amount").desc_nulls_last(),
            F.col("currency").asc_nulls_last(),
            F.col("expense_date").asc_nulls_last(),
            F.col("category").asc_nulls_last(),
            F.col("department").asc_nulls_last(),
            F.col("_source_file").asc(),
        ],
    ).cache()
    valid, quarantine = _split(kept)
    silver = valid.select(
        "exp_id",
        "department",
        "category",
        "currency",
        "amount",
        "fx_rate",
        "fx_rate_date",
        "amount_eur",
        "expense_date",
        "expense_date_raw",
        "_batch_date",
        "_source_file",
    )
    return SilverSplit(
        silver,
        quarantine,
        source_count,
        in_batch_duplicates=source_count - late_duplicates - kept.count(),
        late_duplicates=late_duplicates,
    )


# ---------------------------------------------------------------------------
# DQ (checks run on what was actually stored)
# ---------------------------------------------------------------------------
def projects_checks(
    split: SilverSplit, stored: DataFrame, quarantined: int, **ctx
) -> list[DQCheckResult]:
    return [
        check_not_null(stored, "project_id", **ctx),
        check_unique_key(stored, ["project_id"], **ctx),
        check_reconciliation(
            split.source_count, stored.count(), quarantined, split.deduplicated, **ctx
        ),
        check_accepted_values(
            stored, "status", list(VALID_PROJECT_STATUSES), severity="WARN", **ctx
        ),
    ]


def invoices_checks(
    split: SilverSplit, bronze_batch: DataFrame, stored: DataFrame, quarantine: DataFrame, **ctx
) -> list[DQCheckResult]:
    valid_count, quarantined = stored.count(), quarantine.count()
    orphans = quarantine.filter(F.array_contains("dq_reasons", "orphan_project_id")).count()
    return [
        # hard
        check_non_empty_partition(bronze_batch, **ctx),
        check_not_null(stored, "inv_id", **ctx),
        check_unique_key(stored, ["inv_id"], **ctx),
        check_zero_null_eur(stored, "amount_eur", **ctx),
        check_reconciliation(
            split.source_count, valid_count, quarantined, split.deduplicated, **ctx
        ),
        # soft
        check_quarantine_ratio(valid_count, quarantined, **ctx),
        check_ratio_threshold(
            orphans,
            split.source_count,
            check_name="fk_project_id_exists",
            max_ratio=MAX_ORPHAN_RATIO,
            **ctx,
        ),
        check_duplicate_rate(type_invoices(bronze_batch), ["inv_id"], **ctx),
    ]


def expenses_checks(
    split: SilverSplit, bronze_batch: DataFrame, stored: DataFrame, quarantined: int, **ctx
) -> list[DQCheckResult]:
    valid_count = stored.count()
    return [
        # hard
        check_non_empty_partition(bronze_batch, **ctx),
        check_not_null(stored, "exp_id", **ctx),
        check_unique_key(stored, ["exp_id"], **ctx),
        check_zero_null_eur(stored, "amount_eur", **ctx),
        check_reconciliation(
            split.source_count, valid_count, quarantined, split.deduplicated, **ctx
        ),
        # soft
        check_quarantine_ratio(valid_count, quarantined, **ctx),
        check_duplicate_rate(type_expenses(bronze_batch), ["exp_id"], **ctx),
        check_accepted_values(
            stored, "category", list(VALID_EXPENSE_CATEGORIES), severity="WARN", **ctx
        ),
    ]


# ---------------------------------------------------------------------------
# Job
# ---------------------------------------------------------------------------
def _earlier_keys(spark: SparkSession, root: str, dataset: str, key: str, batch_date: str):
    """Keys delivered in Bronze partitions before `batch_date` (for late-duplicate removal)."""
    return (
        spark.read.format("delta")
        .load(bronze_path(root, dataset))
        .filter(F.col("_batch_date") < F.to_date(F.lit(batch_date)))
        .select(clean_str(key).alias(key))
        .filter(F.col(key).isNotNull())
    )


def _stored_partition(spark: SparkSession, path: str, batch_date: str) -> DataFrame:
    return (
        spark.read.format("delta")
        .load(path)
        .filter(F.col("_batch_date") == F.to_date(F.lit(batch_date)))
    )


def run(
    spark: SparkSession,
    batch_date: str,
    lakehouse_root: str | None = None,
    run_id: str | None = None,
) -> dict[str, int]:
    """Build `silver_projects` and the `batch_date` partitions of invoices and expenses."""
    batch_date = validate_batch_date(batch_date)
    root = get_lakehouse_root(lakehouse_root)
    run_id = run_id or default_run_id(batch_date)
    use_corrected_time_parser(spark)
    audit_path = audit_path_for(root)

    fx_path = silver_path(root, FX_TABLE)
    if not DeltaTable.isDeltaTable(spark, fx_path):
        raise RuntimeError(
            f"{fx_path} does not exist: run transform_fx_rates for {batch_date} first."
        )
    fx_daily = spark.read.format("delta").load(fx_path).cache()

    def ctx(table: str) -> dict[str, str]:
        return {"run_id": run_id, "batch_date": batch_date, "layer": "silver", "table_name": table}

    results: list[DQCheckResult] = []

    # 1. silver_projects (full overwrite from the full-load Bronze table)
    projects = build_silver_projects(spark.read.format("delta").load(bronze_path(root, "projects")))
    write_full_table(
        projects.valid.withColumn("_silver_updated_at", F.current_timestamp()),
        silver_path(root, PROJECTS_TABLE),
    )
    write_full_table(
        projects.quarantine.withColumn("_quarantined_at", F.current_timestamp()),
        quarantine_path(root, "projects"),
    )
    stored_projects = spark.read.format("delta").load(silver_path(root, PROJECTS_TABLE))
    project_results = projects_checks(
        projects, stored_projects, projects.quarantine.count(), **ctx(PROJECTS_TABLE)
    )
    write_audit_results(spark, project_results, audit_path)
    results += project_results

    # 2. silver_invoices (partition D only)
    bronze_invoices = read_bronze_partition(spark, root, "invoices", batch_date)
    invoices = build_silver_invoices(
        bronze_invoices,
        stored_projects,
        fx_daily,
        _earlier_keys(spark, root, "invoices", "inv_id", batch_date),
    )
    write_daily_partition(
        invoices.valid.withColumn("_silver_updated_at", F.current_timestamp()),
        silver_path(root, INVOICES_TABLE),
        batch_date,
    )
    write_quarantine(
        spark,
        invoices.quarantine.withColumn("_quarantined_at", F.current_timestamp()),
        quarantine_path(root, "invoices"),
        batch_date,
    )
    stored_invoices = _stored_partition(spark, silver_path(root, INVOICES_TABLE), batch_date)
    invoice_quarantine = _stored_partition(spark, quarantine_path(root, "invoices"), batch_date)
    invoice_results = invoices_checks(
        invoices, bronze_invoices, stored_invoices, invoice_quarantine, **ctx(INVOICES_TABLE)
    )
    write_audit_results(spark, invoice_results, audit_path)
    results += invoice_results

    # 3. silver_expenses (partition D only)
    bronze_expenses = read_bronze_partition(spark, root, "expenses", batch_date)
    expenses = build_silver_expenses(
        bronze_expenses,
        fx_daily,
        _earlier_keys(spark, root, "expenses", "exp_id", batch_date),
    )
    write_daily_partition(
        expenses.valid.withColumn("_silver_updated_at", F.current_timestamp()),
        silver_path(root, EXPENSES_TABLE),
        batch_date,
    )
    write_quarantine(
        spark,
        expenses.quarantine.withColumn("_quarantined_at", F.current_timestamp()),
        quarantine_path(root, "expenses"),
        batch_date,
    )
    stored_expenses = _stored_partition(spark, silver_path(root, EXPENSES_TABLE), batch_date)
    expense_quarantined = _stored_partition(
        spark, quarantine_path(root, "expenses"), batch_date
    ).count()
    expense_results = expenses_checks(
        expenses, bronze_expenses, stored_expenses, expense_quarantined, **ctx(EXPENSES_TABLE)
    )
    write_audit_results(spark, expense_results, audit_path)
    results += expense_results

    counts = {
        "projects": stored_projects.count(),
        "invoices_valid": stored_invoices.count(),
        "invoices_quarantined": invoice_quarantine.count(),
        "invoices_dedup": invoices.deduplicated,
        "expenses_valid": stored_expenses.count(),
        "expenses_quarantined": expense_quarantined,
        "expenses_dedup": expenses.deduplicated,
    }
    fx_daily.unpersist()
    enforce_dq_gate(results)
    return counts


def main() -> None:
    args = parse_silver_args("Build silver_projects, silver_invoices and silver_expenses.")
    run_silver_cli("silver-transform-invoices-expenses", run, args, label="invoices_expenses")


if __name__ == "__main__":
    main()
