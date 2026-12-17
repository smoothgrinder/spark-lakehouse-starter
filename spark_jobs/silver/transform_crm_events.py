"""Silver job: `bronze/crm_events` -> `silver/silver_crm_events` + `silver_quarantine/crm_events`.

Processes one `_batch_date` at a time and replaces only that partition (idempotent).

1. Deduplicate by `event_id`. Deterministic tie-breaker: keep the row with the latest
   `_ingested_at`, then latest `timestamp`, then lowest `client_id`, `event_type`, and
   `payload`. Rows with NULL `event_id` are all retained for quarantine. `_duplicate_count`
   records how many raw rows shared the `event_id`.
2. Parse `timestamp` into UTC `TIMESTAMP` (`event_timestamp`) and `event_date`, retain
   `payload_raw`, extract `payload_attributes` (`map<string, string>`) plus typed fields
   across all 5 `event_type` variants (`page_view`, `support_ticket`, `contract_renewal`,
   `api_call`, `meeting_logged`).
3. Enrich with `silver/silver_clients` (`client_name`, `client_tier`) using an explicit
   skew-handling strategy for `VIP_CORP_001` (~45% of all events):
   - `broadcast` (default): `F.broadcast(clients)` avoids shuffling skewed events.
   - `salted`: salts `client_id` across 16 buckets and explodes `clients` across 0..15.
   - `aqe`: Sort-Merge Join with Spark AQE skew-join optimization enabled.
   - `baseline`: disables auto-broadcast and AQE to expose skew in Spark UI evidence.
   The Spark settings required by `aqe` / `baseline` are active for the whole `run()`
   (Spark is lazy, so they must still be set when the join is actually executed).
4. Route invalid/orphan rows to `silver_quarantine/crm_events` with `dq_reasons` and audit
   all checks in `dq/dq_audit_results`.

Reference: `docs/STUDENT_ASSIGNMENT.md` (Sections 3.1, 4.2.B.6), `docs/SANITY_CHECKS.md`,
`docs/SILVER_PLAN.md`, and `docs/SILVER_HANDOFF.md`.
"""

from __future__ import annotations

import argparse
import uuid
from collections.abc import Iterator
from contextlib import contextmanager
from datetime import date, datetime, timezone

from delta.tables import DeltaTable
from pyspark.sql import Column, DataFrame, SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, IntegerType, MapType, StringType

from dq.checks import check_batch_date, check_quarantine_ratio
from dq.framework import (
    DQCheckResult,
    check_not_null,
    enforce_dq_gate,
    write_audit_results,
)
from spark_jobs.common.bronze_io import write_daily
from spark_jobs.common.spark_session import get_lakehouse_root, get_spark_session, join_path

TABLE_NAME = "silver_crm_events"
QUARANTINE_RATIO_MAX = 0.08
DUPLICATE_RATIO_MAX = 0.10
SALT_BUCKETS = 16
VALID_EVENT_TYPES = (
    "page_view",
    "support_ticket",
    "contract_renewal",
    "api_call",
    "meeting_logged",
)
VALID_SKEW_STRATEGIES = ("broadcast", "salted", "aqe", "baseline")
REASONS = (
    "missing_event_id",
    "missing_client_id",
    "invalid_event_type",
    "invalid_timestamp",
    "invalid_payload_json",
    "unknown_client_id",
)

# Spark settings that must be active while the job executes, per skew strategy.
_STRATEGY_CONF: dict[str, dict[str, str]] = {
    "broadcast": {},
    "salted": {},
    "aqe": {
        "spark.sql.autoBroadcastJoinThreshold": "-1",
        "spark.sql.adaptive.enabled": "true",
        "spark.sql.adaptive.skewJoin.enabled": "true",
    },
    "baseline": {
        "spark.sql.autoBroadcastJoinThreshold": "-1",
        "spark.sql.adaptive.enabled": "false",
        "spark.sql.adaptive.skewJoin.enabled": "false",
    },
}


@contextmanager
def _temporary_conf(spark: SparkSession, overrides: dict[str, str]) -> Iterator[None]:
    """Set Spark confs for the duration of the block, then restore (or unset) them."""
    previous = {key: spark.conf.get(key, None) for key in overrides}
    for key, value in overrides.items():
        spark.conf.set(key, value)
    try:
        yield
    finally:
        for key, old in previous.items():
            if old is None:
                spark.conf.unset(key)
            else:
                spark.conf.set(key, old)


def _clean_str(column_name: str) -> Column:
    trimmed = F.trim(F.col(column_name))
    return F.when(F.length(trimmed) == 0, F.lit(None).cast("string")).otherwise(trimmed)


def _parse_utc_timestamp(col_name: str) -> Column:
    """Parse ISO-8601 timestamp strings into UTC TIMESTAMP."""
    raw = _clean_str(col_name)
    iso_utc = F.regexp_replace(raw, r"Z$", "")
    parsed = F.coalesce(
        F.to_timestamp(raw),
        F.to_timestamp(iso_utc, "yyyy-MM-dd'T'HH:mm:ss"),
        F.to_timestamp(iso_utc, "yyyy-MM-dd'T'HH:mm:ss.SSS"),
        F.to_timestamp(iso_utc, "yyyy-MM-dd'T'HH:mm:ss.SSSSSS"),
        F.to_timestamp(raw, "yyyy-MM-dd HH:mm:ss"),
    )
    return F.to_utc_timestamp(parsed, "UTC")


def deduplicate(bronze_day: DataFrame) -> DataFrame:
    """Keep one row per `event_id`; NULL `event_id` rows are all kept for quarantine."""
    tie_break = Window.partitionBy("event_id").orderBy(
        F.col("_ingested_at").desc(),
        F.col("timestamp").desc_nulls_last(),
        F.col("client_id").asc_nulls_last(),
        F.col("event_type").asc_nulls_last(),
        F.col("payload").asc_nulls_last(),
    )
    ranked = bronze_day.withColumn("_rn", F.row_number().over(tie_break)).withColumn(
        "_duplicate_count", F.count(F.lit(1)).over(Window.partitionBy("event_id"))
    )
    keep = F.col("event_id").isNull() | (F.col("_rn") == 1)
    return (
        ranked.filter(keep)
        .withColumn(
            "_duplicate_count",
            F.when(F.col("event_id").isNull(), F.lit(1)).otherwise(F.col("_duplicate_count")),
        )
        .drop("_rn")
    )


def _extract_payload_fields(df: DataFrame) -> DataFrame:
    """Parse polymorphic JSON `payload_raw` across all 5 `event_type` variants."""
    payload_col = F.col("payload_raw")
    return (
        df.withColumn(
            "payload_attributes",
            F.from_json(payload_col, MapType(StringType(), StringType())),
        )
        .withColumn(
            "api_latency_ms",
            F.when(
                F.col("event_type") == "api_call",
                F.coalesce(
                    F.get_json_object(payload_col, "$.latency_ms"),
                    F.get_json_object(payload_col, "$.api_latency_ms"),
                    F.get_json_object(payload_col, "$.response_time_ms"),
                ).cast(DoubleType()),
            ),
        )
        .withColumn(
            "ticket_severity",
            F.when(
                F.col("event_type") == "support_ticket",
                F.lower(
                    F.coalesce(
                        F.get_json_object(payload_col, "$.severity"),
                        F.get_json_object(payload_col, "$.priority"),
                    )
                ),
            ),
        )
        .withColumn(
            "is_critical_ticket",
            F.when(
                F.col("event_type") == "support_ticket",
                F.coalesce(F.col("ticket_severity") == F.lit("critical"), F.lit(False)),
            ).otherwise(F.lit(False)),
        )
        .withColumn(
            "arr_delta_eur",
            F.when(
                F.col("event_type") == "contract_renewal",
                F.coalesce(
                    F.get_json_object(payload_col, "$.arr_delta_eur"),
                    F.get_json_object(payload_col, "$.pipeline_arr_delta_eur"),
                    F.get_json_object(payload_col, "$.arr_delta"),
                ).cast(DoubleType()),
            ),
        )
        .withColumn(
            "page_path",
            F.when(
                F.col("event_type") == "page_view",
                F.coalesce(
                    F.get_json_object(payload_col, "$.page"),
                    F.get_json_object(payload_col, "$.path"),
                    F.get_json_object(payload_col, "$.url"),
                    F.get_json_object(payload_col, "$.page_url"),
                ),
            ),
        )
        .withColumn(
            "meeting_duration_min",
            F.when(
                F.col("event_type") == "meeting_logged",
                F.coalesce(
                    F.get_json_object(payload_col, "$.duration_min"),
                    F.get_json_object(payload_col, "$.duration_minutes"),
                ).cast(IntegerType()),
            ),
        )
    )


def _join_clients_with_strategy(
    events_df: DataFrame,
    clients_df: DataFrame,
    strategy: str,
) -> DataFrame:
    """Enrich `events_df` with `silver_clients` using the selected skew strategy.

    The Spark confs needed by `aqe` / `baseline` are applied by `run()` around the whole
    execution (see `_STRATEGY_CONF`); here the strategy only shapes the plan.
    """
    if strategy not in VALID_SKEW_STRATEGIES:
        raise ValueError(
            f"Unsupported skew_strategy={strategy!r}; expected one of {VALID_SKEW_STRATEGIES}"
        )

    dim_df = clients_df.select(
        F.col("client_id"),
        F.col("client_name"),
        F.col("tier").alias("client_tier"),
    )

    if strategy == "broadcast":
        return events_df.join(F.broadcast(dim_df), on="client_id", how="left")

    if strategy == "salted":
        salt_expr = F.pmod(F.monotonically_increasing_id(), F.lit(SALT_BUCKETS))
        salted_events = events_df.withColumn(
            "_salt",
            F.when(F.col("client_id").isNotNull(), salt_expr).otherwise(F.lit(0)).cast("int"),
        )
        salted_dim = dim_df.withColumn(
            "_salt", F.explode(F.sequence(F.lit(0), F.lit(SALT_BUCKETS - 1)))
        )
        return salted_events.join(salted_dim, on=["client_id", "_salt"], how="left").drop("_salt")

    # `aqe` and `baseline`: force a Sort-Merge Join; AQE behaviour comes from session confs.
    return events_df.hint("merge").join(dim_df.hint("merge"), on="client_id", how="left")


def evaluate(
    spark: SparkSession,  # noqa: ARG001 - kept for API compatibility
    dedup_df: DataFrame,
    clients_df: DataFrame,
    *,
    skew_strategy: str = "broadcast",
) -> DataFrame:
    """Parse timestamps/payloads, join `silver_clients`, and build `dq_reasons`."""
    parsed = (
        dedup_df.withColumn("event_id", _clean_str("event_id"))
        .withColumn("client_id", _clean_str("client_id"))
        .withColumn("event_type", _clean_str("event_type"))
        .withColumn("payload_raw", _clean_str("payload"))
        .withColumn("event_timestamp", _parse_utc_timestamp("timestamp"))
        .withColumn("event_date", F.to_date(F.col("event_timestamp")))
    )
    extracted = _extract_payload_fields(parsed).drop("payload")
    joined = _join_clients_with_strategy(extracted, clients_df, skew_strategy)

    reasons = F.array_compact(
        F.array(
            F.when(F.col("event_id").isNull(), F.lit("missing_event_id")),
            F.when(F.col("client_id").isNull(), F.lit("missing_client_id")),
            F.when(
                F.col("event_type").isNull() | (~F.col("event_type").isin(*VALID_EVENT_TYPES)),
                F.lit("invalid_event_type"),
            ),
            F.when(F.col("event_timestamp").isNull(), F.lit("invalid_timestamp")),
            F.when(
                F.col("payload_raw").isNull() | F.col("payload_attributes").isNull(),
                F.lit("invalid_payload_json"),
            ),
            F.when(
                F.col("client_id").isNotNull() & F.col("client_tier").isNull(),
                F.lit("unknown_client_id"),
            ),
        )
    )
    return joined.withColumn("dq_reasons", reasons)


def _make_result(
    *,
    run_id: str,
    batch_date: str,
    check_name: str,
    severity: str,
    failed_count: int,
    total_count: int,
) -> DQCheckResult:
    sev = severity.upper()
    status = "PASS" if failed_count == 0 else ("WARN" if sev == "WARN" else "FAIL")
    return DQCheckResult(
        run_id=run_id,
        batch_date=date.fromisoformat(batch_date),
        layer="silver",
        table_name=TABLE_NAME,
        check_name=check_name,
        severity=sev,
        status=status,
        failed_count=int(failed_count),
        total_count=int(total_count),
        checked_at=datetime.now(timezone.utc),
    )


def crm_checks(
    *,
    valid_df: DataFrame,
    quarantine_df: DataFrame,
    bronze_day: DataFrame,
    batch_date: str,
    run_id: str,
) -> list[DQCheckResult]:
    """Run hard (ERROR) and soft (WARN) DQ checks for `silver_crm_events`."""
    bronze_count = bronze_day.count()
    expected_kept = (
        bronze_day.select("event_id").distinct().filter(F.col("event_id").isNotNull()).count()
        + bronze_day.filter(F.col("event_id").isNull()).count()
    )
    valid_count = valid_df.count()
    quarantine_count = quarantine_df.count()
    kept = valid_count + quarantine_count
    duplicates_removed = bronze_count - kept
    dup_ratio = (duplicates_removed / bronze_count) if bronze_count else 0.0

    reason_counts = {
        r["reason"]: r["n"]
        for r in quarantine_df.select(F.explode("dq_reasons").alias("reason"))
        .groupBy("reason")
        .agg(F.count(F.lit(1)).alias("n"))
        .collect()
    }

    results = [
        check_not_null(
            valid_df,
            "event_id",
            run_id=run_id,
            batch_date=batch_date,
            layer="silver",
            table_name=TABLE_NAME,
            severity="ERROR",
        ),
        check_not_null(
            valid_df,
            "client_id",
            run_id=run_id,
            batch_date=batch_date,
            layer="silver",
            table_name=TABLE_NAME,
            severity="ERROR",
        ),
        check_not_null(
            valid_df,
            "event_timestamp",
            run_id=run_id,
            batch_date=batch_date,
            layer="silver",
            table_name=TABLE_NAME,
            severity="ERROR",
        ),
        check_not_null(
            valid_df,
            "client_tier",
            run_id=run_id,
            batch_date=batch_date,
            layer="silver",
            table_name=TABLE_NAME,
            severity="ERROR",
        ),
        check_batch_date(
            valid_df,
            run_id=run_id,
            batch_date=batch_date,
            layer="silver",
            table_name=TABLE_NAME,
            severity="ERROR",
        ),
        _make_result(
            run_id=run_id,
            batch_date=batch_date,
            check_name="unique_event_id",
            severity="ERROR",
            failed_count=valid_count - valid_df.select("event_id").distinct().count(),
            total_count=valid_count,
        ),
        _make_result(
            run_id=run_id,
            batch_date=batch_date,
            check_name="row_reconciliation",
            severity="ERROR",
            failed_count=abs(kept - expected_kept),
            total_count=bronze_count,
        ),
        check_quarantine_ratio(
            valid_count,
            quarantine_count,
            max_ratio=QUARANTINE_RATIO_MAX,
            run_id=run_id,
            batch_date=batch_date,
            layer="silver",
            table_name=TABLE_NAME,
            severity="WARN",
        ),
        _make_result(
            run_id=run_id,
            batch_date=batch_date,
            check_name="duplicate_rate",
            severity="WARN",
            failed_count=duplicates_removed if dup_ratio > DUPLICATE_RATIO_MAX else 0,
            total_count=bronze_count,
        ),
    ]
    results += [
        _make_result(
            run_id=run_id,
            batch_date=batch_date,
            check_name=f"quarantine_{reason}",
            severity="WARN",
            failed_count=reason_counts.get(reason, 0),
            total_count=kept,
        )
        for reason in REASONS
    ]
    return results


def run(
    spark: SparkSession,
    batch_date: str,
    lakehouse_root: str | None = None,
    run_id: str | None = None,
    *,
    skew_strategy: str = "broadcast",
) -> tuple[DataFrame, DataFrame] | None:
    """Build `silver_crm_events` and quarantine for `batch_date`. Returns None if empty."""
    if skew_strategy not in VALID_SKEW_STRATEGIES:
        raise ValueError(
            f"Unsupported skew_strategy={skew_strategy!r}; expected one of {VALID_SKEW_STRATEGIES}"
        )

    lakehouse = get_lakehouse_root(lakehouse_root)
    resolved_run_id = run_id or f"manual-{batch_date}-{uuid.uuid4().hex[:8]}"

    bronze_path = join_path(lakehouse, "bronze", "crm_events")
    clients_path = join_path(lakehouse, "silver", "silver_clients")
    silver_path = join_path(lakehouse, "silver", TABLE_NAME)
    quarantine_path = join_path(lakehouse, "silver_quarantine", "crm_events")
    audit_path = join_path(lakehouse, "dq", "dq_audit_results")

    if not DeltaTable.isDeltaTable(spark, bronze_path):
        print(f"[{TABLE_NAME}] Bronze table missing at {bronze_path}; skipping {batch_date}")
        return None

    bronze_day = (
        spark.read.format("delta")
        .load(bronze_path)
        .filter(F.col("_batch_date") == F.to_date(F.lit(batch_date)))
    )
    if bronze_day.isEmpty():
        print(f"[{TABLE_NAME}] no Bronze rows for {batch_date}, skipping")
        return None

    clients_df = spark.read.format("delta").load(clients_path)

    # Confs must stay active until every action (writes + DQ checks) has executed.
    with _temporary_conf(spark, _STRATEGY_CONF[skew_strategy]):
        evaluated = (
            evaluate(spark, deduplicate(bronze_day), clients_df, skew_strategy=skew_strategy)
            .withColumn("_run_id", F.lit(resolved_run_id))
            .withColumn("_silver_updated_at", F.current_timestamp())
            .cache()
        )
        try:
            valid_df = evaluated.filter(F.size("dq_reasons") == 0).drop("dq_reasons")
            quarantine_df = evaluated.filter(F.size("dq_reasons") > 0)

            write_daily(valid_df, silver_path, batch_date)
            write_daily(quarantine_df, quarantine_path, batch_date)

            results = crm_checks(
                valid_df=valid_df,
                quarantine_df=quarantine_df,
                bronze_day=bronze_day,
                batch_date=batch_date,
                run_id=resolved_run_id,
            )
            write_audit_results(spark, results, audit_path)
        finally:
            evaluated.unpersist()
        enforce_dq_gate(results)
    return valid_df, quarantine_df


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Build silver_crm_events.")
    parser.add_argument("--batch-date", required=True, help="Logical batch date (YYYY-MM-DD).")
    parser.add_argument("--lakehouse-root", default=None, help="Override Lakehouse root path.")
    parser.add_argument("--run-id", default=None, help="Orchestrator run identifier.")
    parser.add_argument(
        "--skew-strategy",
        default="broadcast",
        choices=VALID_SKEW_STRATEGIES,
        help="Join strategy for VIP_CORP_001 skew handling (default: broadcast).",
    )
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    spark = get_spark_session("silver-transform-crm-events")
    try:
        out = run(
            spark,
            args.batch_date,
            args.lakehouse_root,
            args.run_id,
            skew_strategy=args.skew_strategy,
        )
        if out is not None:
            valid_df, quarantine_df = out
            print(
                f"Silver crm_events batch_date={args.batch_date} "
                f"(strategy={args.skew_strategy}): "
                f"valid={valid_df.count()}, quarantined={quarantine_df.count()}"
            )
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
