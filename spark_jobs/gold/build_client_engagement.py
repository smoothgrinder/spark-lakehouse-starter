"""Gold mart: `gold/gold_client_engagement`.

Grain: `(client_id, client_tier, event_type, event_date)`.

Input (Silver): `silver_crm_events` (deduplicated, payload parsed, `client_tier` already joined).

Metrics (definitions: `docs/GOLD_HANDOFF.md`, `docs/SANITY_CHECKS.md` §2):
- `event_count` = count(*).
- `avg_api_latency_ms` = round(avg(`api_latency_ms`), 2). Only `api_call` events carry a latency,
  so it is NULL for the other event types.
- `critical_ticket_count` = `support_ticket` events with `is_critical_ticket` (0 otherwise).
- `pipeline_arr_delta_eur` = round(sum(`arr_delta_eur`), 2), 0 when no event of the group has one
  (only `contract_renewal` events carry an ARR delta).

Skew: `VIP_CORP_001` is ~45 % of all events. No join is needed here (Silver already has the tier),
and a `groupBy` aggregates partially on each partition before the shuffle, so the hot client sends
one partial row per partition and grain key instead of all its events. The skew therefore matters
only for joins (handled in Silver, `docs/architecture.md` §5).

Idempotency: the table is rebuilt from Silver as of `batch_date` (`event_date <= batch_date`) and
fully overwritten, so re-running a date gives the same table.
"""

from __future__ import annotations

import argparse
import uuid

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from spark_jobs.common.spark_session import get_lakehouse_root, get_spark_session, join_path

TABLE_NAME = "gold_client_engagement"
GRAIN = ("client_id", "client_tier", "event_type", "event_date")
OUTPUT_COLUMNS = (
    *GRAIN,
    "event_count",
    "avg_api_latency_ms",
    "critical_ticket_count",
    "pipeline_arr_delta_eur",
)


def build(events: DataFrame) -> DataFrame:
    """Aggregate CRM events on the client × tier × event type × day grain."""
    return (
        events.groupBy(*GRAIN)
        .agg(
            F.count(F.lit(1)).alias("event_count"),
            F.round(F.avg("api_latency_ms"), 2).alias("avg_api_latency_ms"),
            F.coalesce(F.sum(F.col("is_critical_ticket").cast("long")), F.lit(0)).alias(
                "critical_ticket_count"
            ),
            F.round(F.coalesce(F.sum("arr_delta_eur"), F.lit(0.0)), 2).alias(
                "pipeline_arr_delta_eur"
            ),
        )
        .select(*OUTPUT_COLUMNS)
    )


def run(
    spark: SparkSession,
    batch_date: str,
    lakehouse_root: str | None = None,
    run_id: str | None = None,
) -> DataFrame:
    """Rebuild `gold/gold_client_engagement` as of `batch_date` (full overwrite)."""
    lakehouse = get_lakehouse_root(lakehouse_root)
    run_id = run_id or f"manual_{uuid.uuid4().hex[:8]}"

    as_of = F.to_date(F.lit(batch_date))
    events = (
        spark.read.format("delta")
        .load(join_path(lakehouse, "silver", "silver_crm_events"))
        .filter(F.col("event_date") <= as_of)
    )
    result = build(events).select(
        *OUTPUT_COLUMNS,
        as_of.alias("_as_of_date"),
        F.lit(run_id).alias("_run_id"),
        F.current_timestamp().alias("_gold_updated_at"),
    )
    (
        result.write.format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .save(join_path(lakehouse, "gold", TABLE_NAME))
    )
    return result


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Build gold_client_engagement.")
    parser.add_argument("--batch-date", required=True, help="Logical batch date (YYYY-MM-DD).")
    parser.add_argument("--lakehouse-root", default=None, help="Override Lakehouse root path.")
    parser.add_argument("--run-id", default=None, help="Orchestrator run identifier.")
    return parser.parse_args()


if __name__ == "__main__":
    args = parse_args()
    spark = get_spark_session("gold-client-engagement")
    try:
        run(spark, args.batch_date, args.lakehouse_root, args.run_id)
    finally:
        spark.stop()
