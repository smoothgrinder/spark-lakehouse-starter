"""Silver CRM events: typed polymorphic payloads, quarantine and a skew-aware client join.

`bronze/crm_events` -> `silver/silver_crm_events` (+ `silver_quarantine/crm_events`).

What the job does for one `batch_date`:
1. Parse the ISO-8601 `timestamp` into a UTC `event_ts` / `event_date`.
2. Parse the raw `payload` JSON with ONE union schema covering the 5 `event_type`
   variants (`page_view`, `support_ticket`, `contract_renewal`, `api_call`,
   `meeting_logged`). A field that does not belong to an event type stays NULL.
   The original JSON is kept in `payload_raw`.
3. Deduplicate on `event_id` (deterministic: newest ingestion, then source file).
4. Enrich with `client_tier` from `silver_clients` using an explicit skew strategy.
   `VIP_CORP_001` owns ~45% of all events, so a plain shuffle (sort-merge) join sends
   almost half of the rows to ONE task. The 300-row clients table is tiny, so the
   default strategy `broadcast` ships it to every executor and the big side is never
   shuffled. `--skew-strategy baseline` forces the shuffle join, to capture the
   "before" numbers in the Spark History Server.
5. Quarantine rows with `unknown_event_type`, `unparseable_timestamp` or
   `unknown_client_id` (all reasons kept in `dq_reasons`), then run the DQ checks.

Idempotent: the `_batch_date` partition of both tables is replaced, never appended.
"""

from __future__ import annotations

import argparse

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import (
    DoubleType,
    IntegerType,
    StringType,
    StructField,
    StructType,
)

from dq.checks import (
    check_accepted_values,
    check_quarantine_ratio,
    check_reconciliation,
    check_unique_key,
    check_value_range,
)
from dq.framework import check_not_null, enforce_dq_gate, write_audit_results
from spark_jobs.bronze.common import write_daily_partition
from spark_jobs.common.spark_session import get_lakehouse_root, get_spark_session, join_path
from spark_jobs.silver.common import default_run_id, write_quarantine

EVENT_TYPES = ("page_view", "support_ticket", "contract_renewal", "api_call", "meeting_logged")
SKEW_STRATEGIES = ("broadcast", "baseline")
TIMESTAMP_FORMAT = "yyyy-MM-dd'T'HH:mm:ssX"

# Union of the payload fields of all 5 event types (field -> Spark type).
PAYLOAD_SCHEMA = StructType(
    [
        StructField("ticket_id", StringType()),
        StructField("severity", StringType()),
        StructField("module", StringType()),
        StructField("sla_hours", IntegerType()),
        StructField("path", StringType()),
        StructField("referrer", StringType()),
        StructField("duration_sec", IntegerType()),
        StructField("device", StringType()),
        StructField("endpoint", StringType()),
        StructField("status_code", IntegerType()),
        StructField("latency_ms", DoubleType()),
        StructField("region", StringType()),
        StructField("attendees_count", IntegerType()),
        StructField("meeting_type", StringType()),
        StructField("outcome", StringType()),
        StructField("next_step_days", IntegerType()),
        StructField("opportunity_id", StringType()),
        StructField("stage", StringType()),
        StructField("arr_delta_eur", DoubleType()),
        StructField("probability", DoubleType()),
    ]
)


def parse_events(bronze_df: DataFrame) -> DataFrame:
    """Typed events: UTC timestamp + payload fields (before validation / enrichment)."""
    return (
        bronze_df.withColumn("event_id", F.trim("event_id"))
        .withColumn("client_id", F.trim("client_id"))
        .withColumn("event_type", F.lower(F.trim("event_type")))
        .withColumn("event_ts", F.to_timestamp("timestamp", TIMESTAMP_FORMAT))
        .withColumn("event_date", F.to_date("event_ts"))
        .withColumn("payload_raw", F.col("payload"))
        .withColumn("_p", F.from_json("payload", PAYLOAD_SCHEMA))
        .select(
            "event_id",
            "client_id",
            "event_type",
            "timestamp",
            "event_ts",
            "event_date",
            "payload_raw",
            # support_ticket
            F.col("_p.ticket_id").alias("ticket_id"),
            F.col("_p.severity").alias("ticket_priority"),
            F.col("_p.module").alias("ticket_module"),
            F.col("_p.sla_hours").alias("sla_hours"),
            F.when(F.col("event_type") == "support_ticket", F.col("_p.severity") == "critical")
            .cast("boolean")
            .alias("is_critical_ticket"),
            # page_view
            F.col("_p.path").alias("page_path"),
            F.col("_p.referrer").alias("referrer"),
            F.col("_p.duration_sec").alias("duration_sec"),
            F.col("_p.device").alias("device"),
            # api_call
            F.col("_p.endpoint").alias("endpoint"),
            F.col("_p.status_code").alias("status_code"),
            F.col("_p.latency_ms").alias("api_latency_ms"),
            F.col("_p.region").alias("region"),
            # meeting_logged
            F.col("_p.attendees_count").alias("attendees_count"),
            F.col("_p.meeting_type").alias("meeting_type"),
            F.col("_p.outcome").alias("meeting_outcome"),
            F.col("_p.next_step_days").alias("next_step_days"),
            # contract_renewal
            F.col("_p.opportunity_id").alias("opportunity_id"),
            F.col("_p.stage").alias("renewal_stage"),
            F.col("_p.arr_delta_eur").alias("arr_delta_eur"),
            F.col("_p.probability").alias("renewal_probability"),
            "_source_file",
            "_ingested_at",
        )
    )


def deduplicate_events(events: DataFrame) -> DataFrame:
    """One row per `event_id`: newest ingestion wins, then the lexicographically first file."""
    window = Window.partitionBy("event_id").orderBy(
        F.col("_ingested_at").desc(), F.col("_source_file").asc()
    )
    return (
        events.withColumn("_rn", F.row_number().over(window)).filter(F.col("_rn") == 1).drop("_rn")
    )


def enrich_with_client_tier(
    events: DataFrame, clients: DataFrame, strategy: str = "broadcast"
) -> DataFrame:
    """Left-join `client_tier` onto the events with an explicit skew strategy.

    - `broadcast` (default): the small `clients` table is broadcast, no shuffle of events.
    - `baseline`: forces a shuffle sort-merge join on `client_id` (skewed: one task gets
      the ~45% of events of `VIP_CORP_001`). Only for before/after comparison.
    """
    if strategy not in SKEW_STRATEGIES:
        raise ValueError(f"Unknown skew strategy {strategy!r}; use one of {SKEW_STRATEGIES}.")
    dim = clients.select("client_id", F.col("tier").alias("client_tier"))
    dim = F.broadcast(dim) if strategy == "broadcast" else dim.hint("merge")
    side = events.hint("merge") if strategy == "baseline" else events
    return side.join(dim, on="client_id", how="left")


def split_valid_and_quarantine(enriched: DataFrame, batch_date: str) -> tuple[DataFrame, DataFrame]:
    """Attach `dq_reasons` and split into valid rows and quarantine rows."""
    reasons = F.array(
        F.when(~F.col("event_type").isin(*EVENT_TYPES), F.lit("unknown_event_type")),
        F.when(F.col("event_ts").isNull(), F.lit("unparseable_timestamp")),
        F.when(
            F.col("client_id").isNull() | F.col("client_tier").isNull(),
            F.lit("unknown_client_id"),
        ),
    )
    evaluated = enriched.withColumn(
        "dq_reasons", F.filter(reasons, lambda reason: reason.isNotNull())
    ).withColumn("_batch_date", F.to_date(F.lit(batch_date)))

    quarantine = evaluated.filter(F.size("dq_reasons") > 0).select(
        "event_id",
        "client_id",
        "event_type",
        "timestamp",
        F.col("payload_raw").alias("payload"),
        "dq_reasons",
        "_batch_date",
        "_source_file",
    )
    valid = (
        evaluated.filter(F.size("dq_reasons") == 0)
        .drop("dq_reasons", "timestamp", "_ingested_at")
        .withColumn("_silver_updated_at", F.current_timestamp())
    )
    return valid, quarantine


def transform_crm_events(
    spark: SparkSession,
    batch_date: str,
    lakehouse_root: str | None = None,
    run_id: str | None = None,
    skew_strategy: str = "broadcast",
) -> dict[str, int]:
    """Build `silver_crm_events` + `silver_quarantine/crm_events` for one batch date."""
    root = get_lakehouse_root(lakehouse_root)
    resolved_run_id = run_id or default_run_id(batch_date)
    silver_path = join_path(root, "silver", "silver_crm_events")
    quarantine_path = join_path(root, "silver_quarantine", "crm_events")
    audit_path = join_path(root, "dq", "dq_audit_results")

    bronze = spark.read.format("delta").load(join_path(root, "bronze", "crm_events"))
    source = bronze.filter(F.col("_batch_date") == F.to_date(F.lit(batch_date)))
    clients = spark.read.format("delta").load(join_path(root, "silver", "silver_clients"))

    deduplicated = deduplicate_events(parse_events(source))
    enriched = enrich_with_client_tier(deduplicated, clients, skew_strategy)
    valid, quarantine = split_valid_and_quarantine(enriched, batch_date)

    # Persist first, then check what was actually written (and count once from disk).
    write_daily_partition(valid, silver_path, batch_date)
    write_quarantine(spark, quarantine, quarantine_path, batch_date)

    today = F.col("_batch_date") == F.to_date(F.lit(batch_date))
    silver_today = spark.read.format("delta").load(silver_path).filter(today)
    quarantine_today = spark.read.format("delta").load(quarantine_path).filter(today)
    source_count = source.count()
    valid_count = silver_today.count()
    quarantined_count = quarantine_today.count()
    deduplicated_count = source_count - valid_count - quarantined_count

    ctx = {"run_id": resolved_run_id, "batch_date": batch_date, "layer": "silver"}
    table = "silver_crm_events"
    results = [
        check_not_null(silver_today, "event_id", table_name=table, severity="ERROR", **ctx),
        check_not_null(silver_today, "event_ts", table_name=table, severity="ERROR", **ctx),
        check_unique_key(silver_today, ["event_id"], table_name=table, **ctx),
        check_accepted_values(
            silver_today, "event_type", EVENT_TYPES, allow_null=False, table_name=table, **ctx
        ),
        check_value_range(silver_today, "api_latency_ms", min_value=0, table_name=table, **ctx),
        check_reconciliation(
            source_count,
            valid_count,
            quarantined_count,
            deduplicated_count,
            table_name=table,
            run_id=resolved_run_id,
            batch_date=batch_date,
        ),
        check_quarantine_ratio(
            valid_count,
            quarantined_count,
            table_name=table,
            run_id=resolved_run_id,
            batch_date=batch_date,
        ),
    ]
    write_audit_results(spark, results, audit_path)
    enforce_dq_gate(results)

    return {
        "source": source_count,
        "valid": valid_count,
        "quarantined": quarantined_count,
        "deduplicated": deduplicated_count,
    }


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Build silver_crm_events.")
    parser.add_argument("--batch-date", required=True, help="Logical batch date (YYYY-MM-DD).")
    parser.add_argument("--lakehouse-root", default=None, help="Override Lakehouse root path.")
    parser.add_argument("--run-id", default=None, help="Orchestrator run identifier.")
    parser.add_argument(
        "--skew-strategy",
        choices=SKEW_STRATEGIES,
        default="broadcast",
        help="Client join strategy: broadcast (optimized) or baseline (skewed shuffle join).",
    )
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    spark = get_spark_session(f"silver-crm-events-{args.skew_strategy}")
    try:
        counts = transform_crm_events(
            spark, args.batch_date, args.lakehouse_root, args.run_id, args.skew_strategy
        )
        print(
            f"[silver] silver_crm_events batch_date={args.batch_date} "
            f"valid={counts['valid']} quarantined={counts['quarantined']} "
            f"deduplicated={counts['deduplicated']} (skew_strategy={args.skew_strategy})"
        )
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
