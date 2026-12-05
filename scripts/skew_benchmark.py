"""Skew benchmark for the `silver_crm_events` client join (task C2).

Runs the same query in two modes so the Spark History Server (http://localhost:18080) can
show the difference between them:

- `baseline`:  shuffle sort-merge join on `client_id` (AQE and broadcast disabled).
               `VIP_CORP_001` owns ~45% of the events, so ONE task receives ~45% of the rows.
- `broadcast`: the 300-row clients table is broadcast to every executor; the events are not
               shuffled for the join (the strategy used by `transform_crm_events.py`).

The events are replicated `--replicate` times so the stages run long enough to measure.
This only multiplies rows; the key distribution (and therefore the skew) is unchanged.

Usage (inside the Spark container):
    spark-submit --master spark://spark-master:7077 /opt/workspace/scripts/skew_benchmark.py \
        --mode baseline
"""

from __future__ import annotations

import argparse
import time

from pyspark.sql import functions as F

from spark_jobs.common.spark_session import get_lakehouse_root, get_spark_session, join_path


def main() -> None:
    parser = argparse.ArgumentParser(description="Skew benchmark for the CRM client join.")
    parser.add_argument("--mode", choices=("baseline", "broadcast"), required=True)
    parser.add_argument("--replicate", type=int, default=50, help="Row multiplier (default 50).")
    parser.add_argument("--lakehouse-root", default=None)
    args = parser.parse_args()

    extra = {"spark.sql.adaptive.enabled": "true", "spark.sql.adaptive.skewJoin.enabled": "false"}
    if args.mode == "baseline":
        extra = {
            "spark.sql.adaptive.enabled": "false",
            "spark.sql.autoBroadcastJoinThreshold": "-1",
        }
    spark = get_spark_session(f"skew-benchmark-{args.mode}", extra_conf=extra)
    root = get_lakehouse_root(args.lakehouse_root)
    try:
        events = spark.read.format("delta").load(join_path(root, "silver", "silver_crm_events"))
        clients = spark.read.format("delta").load(join_path(root, "silver", "silver_clients"))
        copies = spark.range(args.replicate).withColumnRenamed("id", "_copy")
        big = events.select("event_id", "client_id", "event_type").crossJoin(copies)
        dim = clients.select("client_id", F.col("tier").alias("client_tier"))
        dim = F.broadcast(dim) if args.mode == "broadcast" else dim.hint("merge")
        joined = (big.hint("merge") if args.mode == "baseline" else big).join(
            dim, on="client_id", how="left"
        )

        started = time.time()
        result = joined.groupBy("client_tier", "event_type").count()
        rows = result.count()
        total = result.agg(F.sum("count")).first()[0]
        elapsed = time.time() - started
        print(
            f"[skew] mode={args.mode} input_rows={total} result_groups={rows} "
            f"elapsed_s={elapsed:.1f} app_id={spark.sparkContext.applicationId}"
        )
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
