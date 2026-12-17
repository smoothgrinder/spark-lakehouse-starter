# Operations Runbook

> **Instructions:** Keep this runbook up to date with your verified commands, backfill procedures, and troubleshooting notes.

---

## 1. Prerequisites & Environment Setup

- **Required:** Docker Desktop (with Docker Compose v2)
- **Optional (local linting / IDE support):** [`uv`](https://docs.astral.sh/uv/) (Python 3.11–3.12)

1. Create your local environment file from the template:
   ```bash
   cp .env.example .env
   ```
   *(On Linux/macOS, update `AIRFLOW_UID` in `.env` with `id -u` so container logs/outputs match your host user.)*

2. Build and start the local stack:
   ```bash
   docker compose up -d --build
   ```
   To include the optional local **MinIO** S3-compatible object store:
   ```bash
   docker compose --profile minio up -d --build
   ```

3. Verify all services are healthy:
   ```bash
   docker compose ps
   ```

---

## 2. Downloading & Verifying the Landing Dataset

Configure the Cloudflare R2 credentials provided by your instructor in `.env` (`R2_ACCOUNT_ID`, `R2_BUCKET_NAME`, `R2_PREFIX=course-2026`, `R2_STUDENT_ACCESS_KEY_ID`, `R2_STUDENT_SECRET_ACCESS_KEY`). The downloader reads `MANIFEST.sha256` under `R2_PREFIX`, downloads and verifies the ZIP archive, and extracts the 200-day dataset (`2026-01-01` – `2026-07-19`) into `./data/landing`.

### macOS / Linux / Git Bash
```bash
# Download & verify using MANIFEST.sha256 from Cloudflare R2 (.env)
./scripts/download_data.sh

# Force re-download if ./data/landing already exists
./scripts/download_data.sh --force

# Verify existing ./data/landing without re-downloading
./scripts/download_data.sh --verify-only
```

### Windows (PowerShell)
```powershell
# Download & verify using MANIFEST.sha256 from Cloudflare R2 (.env)
.\scripts\download_data.ps1

# Force re-download if .\data\landing already exists
.\scripts\download_data.ps1 -Force

# Verify existing .\data\landing without re-downloading
.\scripts\download_data.ps1 -VerifyOnly
```

### Inside the Spark Container (no local Python/uv required)
```bash
docker compose run --rm spark-master python3 /opt/workspace/scripts/download_data.py
```

---

## 3. Running Individual PySpark Jobs

Execute PySpark jobs inside the `spark-master` container against the local Spark cluster (or `local[*]`):

```bash
# Reference Bronze job (clients)
docker compose exec spark-master spark-submit \
  --master spark://spark-master:7077 \
  /opt/workspace/spark_jobs/bronze/ingest_clients.py \
  --batch-date 2026-01-01

# Reference Silver job (clients + quarantine + sample DQ audit)
docker compose exec spark-master spark-submit \
  --master spark://spark-master:7077 \
  /opt/workspace/spark_jobs/silver/transform_clients.py \
  --batch-date 2026-01-01

# Reference Gold job (project profitability)
docker compose exec spark-master spark-submit \
  --master spark://spark-master:7077 \
  /opt/workspace/spark_jobs/gold/build_project_profitability.py \
  --batch-date 2026-01-14 --run-id manual_gold

# Layer DQ gates (Bronze / Silver / Gold)
docker compose exec spark-master spark-submit \
  --master spark://spark-master:7077 \
  /opt/workspace/dq/bronze_gate.py \
  --batch-date 2026-01-14 --run-id manual_dq

docker compose exec spark-master spark-submit \
  --master spark://spark-master:7077 \
  /opt/workspace/dq/silver_gate.py \
  --batch-date 2026-01-14 --run-id manual_dq

docker compose exec spark-master spark-submit \
  --master spark://spark-master:7077 \
  /opt/workspace/dq/gold_gate.py \
  --batch-date 2026-01-14 --run-id manual_dq
```

### Running Unit Tests
```bash
docker compose run --rm spark-master pytest -v
```

---

## 4. Daily Runs & Historical Backfills (Airflow)

1. Open the Airflow UI at `http://localhost:8080` (default credentials: `admin` / `admin`).
2. Unpause the `medallion_daily_pipeline` DAG.
3. Trigger a single logical date or run a backfill via CLI:

```bash
# Trigger a single batch date
docker compose exec airflow-scheduler airflow dags trigger medallion_daily_pipeline --logical-date 2026-01-01

# 14-day verification slice (2026-01-01 to 2026-01-14)
docker compose exec airflow-scheduler airflow dags backfill medallion_daily_pipeline \
  --start-date 2026-01-01 \
  --end-date 2026-01-14

# Full 200-day dev backfill (2026-01-01 to 2026-07-19)
docker compose exec airflow-scheduler airflow dags backfill medallion_daily_pipeline \
  --start-date 2026-01-01 \
  --end-date 2026-07-19

# Incremental / holdout catch-up (2026-07-20 to 2026-09-27, when holdout data is mounted)
docker compose exec airflow-scheduler airflow dags backfill medallion_daily_pipeline \
  --start-date 2026-07-20 \
  --end-date 2026-09-27
```

**Execution notes:**
- `medallion_daily_pipeline` sets `max_active_runs=1` and `depends_on_past=False`, so backfills execute one logical `batch_date` at a time in chronological order. This guarantees that stateful cumulative jobs (`silver_employees_scd2`, `silver_fx_rates_daily`, and point-in-time Gold rebuilds) observe consistent history without concurrent Delta write conflicts.
- `gold_employee_churn_features` writes its snapshot starting on `2026-01-17` (Day 17 / Wave 1 cut-off); before that date it returns without writing, and `dq_gold_gate` + `refresh_reporting_layer` treat it as optional until `2026-01-17`.
- *Observed runtimes (to be recorded after the full Gold merge & backfill run).*

---

## 5. Idempotency Verification Procedure

Re-running the same `batch_date` must leave row counts unchanged across Bronze, Silver, Quarantine, Gold, and `dq_audit_results`:

```bash
# 1. Run (or re-trigger) a logical date, e.g. 2026-01-14
docker compose exec airflow-scheduler airflow dags trigger medallion_daily_pipeline --logical-date 2026-01-14

# 2. Capture Delta row counts per table
docker compose exec spark-master python3 -c "
from pathlib import Path
from spark_jobs.common.spark_session import get_spark_session
spark = get_spark_session('idempotency-check')
root = Path('/opt/workspace/lakehouse')
for layer in ('bronze', 'silver', 'silver_quarantine', 'gold', 'dq'):
    p = root / layer
    if p.exists():
        for tbl in sorted(d for d in p.iterdir() if (d / '_delta_log').is_dir()):
            print(f'{layer}/{tbl.name}: {spark.read.format(\"delta\").load(str(tbl)).count()}')
spark.stop()
"

# 3. Trigger the exact same logical date a second time and re-run step 2.
# Expected: identical row count for every table, including dq/dq_audit_results.
```

How idempotency is enforced per layer:
- **Bronze & Silver daily tables:** `replaceWhere` overwrite on `_batch_date = '<batch_date>'` (full-load dimensions overwrite cleanly).
- **Silver Quarantine:** `DELETE` on `_batch_date = DATE '<batch_date>'` followed by `append`.
- **Gold marts:** rebuilt from Silver rows `<= batch_date` and written with `mode("overwrite")` + `overwriteSchema`.
- **DQ Audit (`dq/dq_audit_results`):** `DELETE` on `(batch_date, layer, table_name)` followed by `append`.

---

## 6. Service Web UIs

| Service | URL | Notes |
| :--- | :--- | :--- |
| **Apache Airflow** | `http://localhost:8080` | Default login: `admin` / `admin` |
| **Spark Master UI** | `http://localhost:8081` | Cluster workers & active applications |
| **Spark Worker UI** | `http://localhost:8082` | Worker executors & logs |
| **Spark History Server** | `http://localhost:18080` | Completed job stages & skew inspection |
| **Streamlit Reporting App** | `http://localhost:8501` | Reads Gold & DQ tables via DuckDB |
| **MinIO Console** *(optional profile)* | `http://localhost:9001` | Default login: `minioadmin` / `minioadmin` |

---

## 7. Troubleshooting & Resetting State

- **Clean Lakehouse Outputs (keep downloaded `./data/landing`):**
  ```bash
  rm -rf ./lakehouse/*
  ```
- **Full Stack Reset (wipes Airflow Postgres metadata database):**
  ```bash
  docker compose down -v
  docker compose up -d --build
  ```
- **Weekend `fx_rates`:** Raw `fx_rates` files are absent on Saturdays and Sundays (`sense_landing_files` checks day-of-week and skips `fx_rates` on weekends; `dq_bronze_gate` allows empty weekend partitions; `silver_fx_rates_daily` forward-fills Friday rates via LOCF).
- **`gold_employee_churn_features` before `2026-01-17`:** The ML snapshot table is only materialized on/after `2026-01-17`. Before that date `dq_gold_gate` and `refresh_reporting_layer` allow it to be absent.
- **Container file permissions:** Airflow runs as UID `50000` while Spark workers run as UID `185`. The DAG prefixes `spark-submit` commands with `umask 000` and sets `spark.hadoop.fs.permissions.umask-mode=000` so Delta logs remain writable across containers.
- **Streamlit / DuckDB refresh:** DuckDB reads Delta tables directly via `delta_scan(...)`. If newly written Gold or DQ updates do not appear in the browser, click **Refresh data** in the sidebar or run `docker compose restart reporting`.
- **Corporate antivirus HTTPS inspection (Windows):** If `uv` or `pip` fails TLS verification behind Avast/corporate HTTPS scanning, pass `--system-certs` (e.g., `uvx --system-certs ruff check .`).
