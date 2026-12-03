"""Data Quality checks suite for Bronze, Silver, and Gold layers.

Implements the reusable Bronze and Silver check suite (`check_unique_key`,
`check_non_empty_partition`, `check_expected_schema`, `check_batch_date`,
`check_scd2_no_overlaps`, `check_zero_null_eur`, `check_quarantine_ratio`).
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from datetime import date, datetime, timezone

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F
from pyspark.sql.types import DataType

from dq.framework import DQCheckResult, _parse_batch_date


def _resolve_status(failed_count: int, severity: str) -> str:
    if failed_count == 0:
        return "PASS"
    if severity.upper() == "WARN":
        return "WARN"
    return "FAIL"


def check_unique_key(
    df: DataFrame,
    key_columns: Sequence[str],
    *,
    run_id: str,
    batch_date: str | date,
    layer: str,
    table_name: str,
    severity: str = "ERROR",
) -> DQCheckResult:
    """Verify uniqueness of primary/composite keys (e.g. `(emp_id, valid_from)`)."""
    if not key_columns:
        raise ValueError("key_columns must contain at least one column name.")

    parsed_date = _parse_batch_date(batch_date)
    total_count = df.count()

    if any(col not in df.columns for col in key_columns):
        failed_count = max(total_count, 1)
    elif total_count == 0:
        failed_count = 0
    else:
        failed_count = total_count - df.select(*key_columns).distinct().count()

    normalized_severity = severity.upper()
    return DQCheckResult(
        run_id=run_id,
        batch_date=parsed_date,
        layer=layer,
        table_name=table_name,
        check_name=f"unique_{'_'.join(key_columns)}",
        severity=normalized_severity,
        status=_resolve_status(failed_count, normalized_severity),
        failed_count=failed_count,
        total_count=total_count,
        checked_at=datetime.now(timezone.utc),
    )


def check_non_empty_partition(
    df: DataFrame,
    *,
    run_id: str,
    batch_date: str | date,
    layer: str,
    table_name: str,
    allow_weekends_empty: bool = False,
    severity: str = "ERROR",
) -> DQCheckResult:
    """Verify mandatory partitions contain >0 rows (accounting for weekend fx_rates)."""
    parsed_date = _parse_batch_date(batch_date)
    row_count = df.count()
    is_weekend = parsed_date.weekday() >= 5

    if row_count > 0 or (allow_weekends_empty and is_weekend):
        failed_count = 0
    else:
        failed_count = 1

    normalized_severity = severity.upper()
    return DQCheckResult(
        run_id=run_id,
        batch_date=parsed_date,
        layer=layer,
        table_name=table_name,
        check_name="non_empty_partition",
        severity=normalized_severity,
        status=_resolve_status(failed_count, normalized_severity),
        failed_count=failed_count,
        total_count=row_count,
        checked_at=datetime.now(timezone.utc),
    )


def check_expected_schema(
    df: DataFrame,
    expected_columns: Sequence[str] | Mapping[str, DataType | str],
    *,
    run_id: str,
    batch_date: str | date,
    layer: str,
    table_name: str,
    severity: str = "ERROR",
) -> DQCheckResult:
    """Verify that expected columns (and optional types) are present on `df`."""
    parsed_date = _parse_batch_date(batch_date)
    actual_fields = {field.name: field.dataType for field in df.schema.fields}

    failed_count = 0
    if isinstance(expected_columns, Mapping):
        total_count = len(expected_columns)
        for col_name, expected_type in expected_columns.items():
            actual_type = actual_fields.get(col_name)
            if actual_type is None:
                failed_count += 1
            elif isinstance(expected_type, DataType):
                if actual_type != expected_type:
                    failed_count += 1
            elif actual_type.simpleString() != expected_type:
                failed_count += 1
    else:
        total_count = len(expected_columns)
        for col_name in expected_columns:
            if col_name not in actual_fields:
                failed_count += 1

    normalized_severity = severity.upper()
    return DQCheckResult(
        run_id=run_id,
        batch_date=parsed_date,
        layer=layer,
        table_name=table_name,
        check_name="expected_schema",
        severity=normalized_severity,
        status=_resolve_status(failed_count, normalized_severity),
        failed_count=failed_count,
        total_count=total_count,
        checked_at=datetime.now(timezone.utc),
    )


def check_batch_date(
    df: DataFrame,
    *,
    run_id: str,
    batch_date: str | date,
    layer: str,
    table_name: str,
    column_name: str = "_batch_date",
    severity: str = "ERROR",
) -> DQCheckResult:
    """Verify that `column_name` is non-null and matches `batch_date` for all rows."""
    parsed_date = _parse_batch_date(batch_date)
    total_count = df.count()

    if column_name not in df.columns:
        failed_count = max(total_count, 1)
    elif total_count == 0:
        failed_count = 0
    else:
        failed_count = df.filter(
            F.col(column_name).isNull() | (F.to_date(F.col(column_name)) != F.lit(parsed_date))
        ).count()

    normalized_severity = severity.upper()
    return DQCheckResult(
        run_id=run_id,
        batch_date=parsed_date,
        layer=layer,
        table_name=table_name,
        check_name=f"valid_{column_name}",
        severity=normalized_severity,
        status=_resolve_status(failed_count, normalized_severity),
        failed_count=failed_count,
        total_count=total_count,
        checked_at=datetime.now(timezone.utc),
    )


def check_scd2_no_overlaps(
    df: DataFrame,
    *,
    run_id: str,
    batch_date: str | date,
    layer: str = "silver",
    table_name: str = "silver_employees_scd2",
    closed_intervals: bool = False,
    severity: str = "ERROR",
) -> DQCheckResult:
    """Verify no overlapping validity intervals per emp_id.

    Defaults to half-open `[valid_from, valid_to)` intervals (matching
    `silver_employees_scd2` where `valid_to == next_valid_from` is contiguous);
    pass `closed_intervals=True` for inclusive `[valid_from, valid_to]`.
    """
    parsed_date = _parse_batch_date(batch_date)
    total_count = df.count()

    w = Window.partitionBy("emp_id").orderBy(
        F.col("valid_from").asc(), F.col("valid_to").asc_nulls_last()
    )
    with_next = df.withColumn("next_valid_from", F.lead("valid_from").over(w))

    if closed_intervals:
        invalid_bounds = F.col("valid_to").isNotNull() & (F.col("valid_from") > F.col("valid_to"))
        overlap_next = F.col("next_valid_from").isNotNull() & (
            F.col("valid_to").isNull() | (F.col("valid_to") >= F.col("next_valid_from"))
        )
    else:
        invalid_bounds = F.col("valid_to").isNotNull() & (F.col("valid_from") >= F.col("valid_to"))
        overlap_next = F.col("next_valid_from").isNotNull() & (
            F.col("valid_to").isNull() | (F.col("valid_to") > F.col("next_valid_from"))
        )

    failed_count = with_next.filter(invalid_bounds | overlap_next).count()

    return DQCheckResult(
        run_id=run_id,
        batch_date=parsed_date,
        layer=layer,
        table_name=table_name,
        check_name="scd2_no_overlaps",
        severity=severity.upper(),
        status=_resolve_status(failed_count, severity),
        failed_count=failed_count,
        total_count=total_count,
        checked_at=datetime.now(timezone.utc),
    )


def check_zero_null_eur(
    df: DataFrame,
    eur_column: str,
    *,
    run_id: str,
    batch_date: str | date,
    layer: str,
    table_name: str,
    severity: str = "ERROR",
) -> DQCheckResult:
    """Verify zero NULL EUR amounts after FX conversion (invoices & expenses)."""
    parsed_date = _parse_batch_date(batch_date)
    total_count = df.count()
    failed_count = df.filter(F.col(eur_column).isNull()).count()

    return DQCheckResult(
        run_id=run_id,
        batch_date=parsed_date,
        layer=layer,
        table_name=table_name,
        check_name=f"zero_null_{eur_column}",
        severity=severity.upper(),
        status=_resolve_status(failed_count, severity),
        failed_count=failed_count,
        total_count=total_count,
        checked_at=datetime.now(timezone.utc),
    )


def check_quarantine_ratio(
    valid_count: int,
    quarantined_count: int,
    *,
    max_ratio: float = 0.08,
    run_id: str,
    batch_date: str | date,
    layer: str = "silver",
    table_name: str,
    severity: str = "WARN",
) -> DQCheckResult:
    """Emit WARN when quarantined_count / (valid_count + quarantined_count) > max_ratio."""
    parsed_date = _parse_batch_date(batch_date)
    total_count = valid_count + quarantined_count
    ratio = (quarantined_count / total_count) if total_count > 0 else 0.0
    failed_count = quarantined_count if ratio > max_ratio else 0

    return DQCheckResult(
        run_id=run_id,
        batch_date=parsed_date,
        layer=layer,
        table_name=table_name,
        check_name="quarantine_ratio",
        severity=severity.upper(),
        status=_resolve_status(failed_count, severity),
        failed_count=failed_count,
        total_count=total_count,
        checked_at=datetime.now(timezone.utc),
    )
