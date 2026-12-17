# Spark UI Skew Evidence (`silver_crm_events` — `VIP_CORP_001`)

Save small, compressed PNG screenshots here comparing the baseline vs. optimized
runs of `spark_jobs/silver/transform_crm_events.py` across the 14-day slice
(`2026-01-01` – `2026-01-14`, 42,507 events, `VIP_CORP_001` = 19,151 / 45.05%):

- `crm_skew_baseline_stage.png` — Spark UI (`http://localhost:4040` or History Server `http://localhost:18080`) stage task-duration summary with `--skew-strategy baseline` (`spark.sql.autoBroadcastJoinThreshold=-1`, AQE skew disabled).
- `crm_skew_optimized_stage.png` — Spark UI stage task-duration summary with `--skew-strategy broadcast` (default Broadcast Hash Join against `silver_clients`).

## Commands (run inside Docker after Step 0 Bronze merges + `silver_clients` build)

```bash
# 1. Baseline (unoptimized Sort-Merge Join exposing VIP_CORP_001 skew)
for d in 2026-01-{01..14}; do
  docker compose exec spark-master spark-submit --master spark://spark-master:7077 \
    /opt/workspace/spark_jobs/silver/transform_crm_events.py \
    --batch-date $d --run-id skew_baseline_$d --skew-strategy baseline
done

# 2. Optimized (Broadcast Hash Join)
for d in 2026-01-{01..14}; do
  docker compose exec spark-master spark-submit --master spark://spark-master:7077 \
    /opt/workspace/spark_jobs/silver/transform_crm_events.py \
    --batch-date $d --run-id manual_$d --skew-strategy broadcast
done
```
