"""Gold data mart builder for `gold_client_engagement`.

Implements the `gold_client_engagement` contract from `docs/STUDENT_ASSIGNMENT.md`
(Section 4.2.C) and `docs/architecture.md` (Section 3.3):
- Grain / Primary Key: `(client_id, client_tier, event_type, event_date)`
- Metrics:
  - `event_count`: total CRM events for the grain
  - `avg_api_latency_ms`: average `latency_ms` for `api_call` events (`NULL` for other types)
  - `critical_ticket_count`: count of `support_ticket` events with `severity = 'critical'`
  - `pipeline_arr_delta_eur`: sum of `arr_delta_eur` for `contract_renewal` events (`0.0` otherwise)
- Recomputed idempotently up to `batch_date` (`_batch_date <= batch_date`) with Spark AQE
  enabled for `VIP_CORP_001` skew resilience, written via `write_delta_overwrite`.
- Persists hard Gold DQ checks to `dq/dq_audit_results` and enforces `enforce_dq_gate`.
"""

from __future__ import annotations

import argparse
import uuid

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from dq.checks import check_non_empty_partition, check_unique_key
from dq.framework import (
    check_expected_columns,
    check_not_null,
    enforce_dq_gate,
    write_audit_results,
)
from spark_jobs.common.io import parse_batch_date, write_delta_overwrite
from spark_jobs.common.spark_session import (
    get_lakehouse_root,
    get_spark_session,
    join_path,
)

GOLD_CLIENT_ENGAGEMENT_REQUIRED_COLUMNS: tuple[str, ...] = (
    "client_id",
    "client_tier",
    "event_type",
    "event_date",
    "event_count",
    "avg_api_latency_ms",
    "critical_ticket_count",
    "pipeline_arr_delta_eur",
)

GOLD_CLIENT_ENGAGEMENT_COLUMNS: tuple[str, ...] = (
    *GOLD_CLIENT_ENGAGEMENT_REQUIRED_COLUMNS,
    "client_name",
    "_batch_date",
    "_gold_updated_at",
)

GOLD_CLIENT_ENGAGEMENT_PK: tuple[str, ...] = (
    "client_id",
    "client_tier",
    "event_type",
    "event_date",
)


def build_client_engagement(
    spark: SparkSession,
    batch_date: str,
    lakehouse_root: str | None = None,
    run_id: str | None = None,
) -> DataFrame:
    """Build `gold/gold_client_engagement` idempotently up to `batch_date`."""
    iso_date = parse_batch_date(batch_date).isoformat()
    resolved_lakehouse = get_lakehouse_root(lakehouse_root)
    resolved_run_id = run_id or f"gold-crm-{iso_date}-{uuid.uuid4().hex[:8]}"

    silver_crm_path = join_path(resolved_lakehouse, "silver", "silver_crm_events")
    gold_path = join_path(resolved_lakehouse, "gold", "gold_client_engagement")
    audit_path = join_path(resolved_lakehouse, "dq", "dq_audit_results")

    crm_df = (
        spark.read.format("delta")
        .load(silver_crm_path)
        .filter(F.col("_batch_date") <= F.to_date(F.lit(iso_date)))
    )

    gold_df = (
        crm_df.groupBy("client_id", "client_tier", "event_type", "event_date")
        .agg(
            F.count(F.lit(1)).cast("bigint").alias("event_count"),
            F.round(
                F.avg(
                    F.when(
                        F.col("event_type") == F.lit("api_call"),
                        F.col("latency_ms").cast("double"),
                    )
                ),
                2,
            ).alias("avg_api_latency_ms"),
            F.sum(
                F.when(
                    (F.col("event_type") == F.lit("support_ticket"))
                    & (F.lower(F.col("severity")) == F.lit("critical")),
                    F.lit(1),
                ).otherwise(F.lit(0))
            )
            .cast("bigint")
            .alias("critical_ticket_count"),
            F.round(
                F.coalesce(
                    F.sum(
                        F.when(
                            F.col("event_type") == F.lit("contract_renewal"),
                            F.col("arr_delta_eur").cast("double"),
                        )
                    ),
                    F.lit(0.0),
                ),
                2,
            ).alias("pipeline_arr_delta_eur"),
            F.first("client_name", ignorenulls=True).alias("client_name"),
        )
        .withColumn("_batch_date", F.to_date(F.lit(iso_date)))
        .withColumn("_gold_updated_at", F.current_timestamp())
        .select(*GOLD_CLIENT_ENGAGEMENT_COLUMNS)
    )

    write_delta_overwrite(gold_df, gold_path)

    persisted_df = spark.read.format("delta").load(gold_path)

    dq_results = [
        check_expected_columns(
            persisted_df,
            GOLD_CLIENT_ENGAGEMENT_REQUIRED_COLUMNS,
            run_id=resolved_run_id,
            batch_date=iso_date,
            layer="gold",
            table_name="gold_client_engagement",
            severity="ERROR",
        ),
        check_non_empty_partition(
            persisted_df,
            run_id=resolved_run_id,
            batch_date=iso_date,
            layer="gold",
            table_name="gold_client_engagement",
            severity="ERROR",
        ),
        *[
            check_not_null(
                persisted_df,
                pk_col,
                run_id=resolved_run_id,
                batch_date=iso_date,
                layer="gold",
                table_name="gold_client_engagement",
                severity="ERROR",
            )
            for pk_col in GOLD_CLIENT_ENGAGEMENT_PK
        ],
        check_not_null(
            persisted_df,
            "event_count",
            run_id=resolved_run_id,
            batch_date=iso_date,
            layer="gold",
            table_name="gold_client_engagement",
            severity="ERROR",
        ),
        check_unique_key(
            persisted_df,
            GOLD_CLIENT_ENGAGEMENT_PK,
            run_id=resolved_run_id,
            batch_date=iso_date,
            layer="gold",
            table_name="gold_client_engagement",
            severity="ERROR",
        ),
    ]

    write_audit_results(spark, dq_results, audit_path)
    enforce_dq_gate(dq_results)

    return persisted_df


def run(
    spark: SparkSession,
    batch_date: str,
    lakehouse_root: str | None = None,
    run_id: str | None = None,
) -> DataFrame:
    """Entrypoint building `gold/gold_client_engagement`."""
    gold_df = build_client_engagement(
        spark,
        batch_date=batch_date,
        lakehouse_root=lakehouse_root,
        run_id=run_id,
    )
    print(f"Gold client_engagement complete for batch_date={batch_date}: rows={gold_df.count()}")
    return gold_df


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Build gold_client_engagement.")
    parser.add_argument("--batch-date", required=True, help="Logical batch date (YYYY-MM-DD).")
    parser.add_argument("--lakehouse-root", default=None, help="Override Lakehouse root path.")
    parser.add_argument("--run-id", default=None, help="Orchestrator run identifier.")
    return parser.parse_args()


if __name__ == "__main__":
    args = parse_args()
    spark = get_spark_session(
        "gold-client-engagement",
        extra_conf={
            "spark.sql.adaptive.enabled": "true",
            "spark.sql.adaptive.skewJoin.enabled": "true",
        },
    )
    try:
        run(spark, args.batch_date, args.lakehouse_root, args.run_id)
    finally:
        spark.stop()
