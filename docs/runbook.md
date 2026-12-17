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
# Trigger a single batch date (Airflow 2.10.5 uses -e / --exec-date)
docker compose exec airflow-scheduler airflow dags trigger medallion_daily_pipeline --exec-date 2026-01-01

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
- **Observed end-to-end DAG runtimes (`2026-01-14`, all 23 tasks):** Pass 1 (`backfill__2026-01-14T00:00:00+00:00`) completed in ~32m 05s; Pass 2 (`idempotency_2026-01-14`) completed in ~31m 21s. *(Days 1–13 Bronze+Silver seeding in a single Spark session took 6,373.9s / ~1h 46m; full 200-day Airflow backfill runtime pending.)*

---

## 5. Idempotency Verification Procedure

Re-running the same `batch_date` must leave row counts unchanged across Bronze, Silver, Quarantine, Gold, and `dq_audit_results`:

```bash
# 1. Run (or re-trigger) a logical date, e.g. 2026-01-14
docker compose exec airflow-scheduler airflow dags backfill --reset-dagruns -y --start-date 2026-01-14 --end-date 2026-01-14 medallion_daily_pipeline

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

# 3. Trigger the exact same date a second time (different timestamp keeps {{ ds }} = 2026-01-14) and re-run step 2.
docker compose exec airflow-scheduler airflow dags trigger medallion_daily_pipeline -e 2026-01-14T00:00:01+00:00 -r idempotency_2026-01-14
# Expected: identical row count for every table, including dq/dq_audit_results.
```

Verified end-to-end Airflow counts for `2026-01-14` (`backfill__2026-01-14T00:00:00+00:00` vs. `idempotency_2026-01-14`, zero differences across all 34 Delta tables):
- **Bronze (10 tables):** `clients` 300, `projects` 800, `survey_questions` 10, `employees` 16,800, `timesheets` 36,368, `fx_rates` 60, `invoices` 4,445, `expenses` 7,191, `crm_events` 42,507, `employee_surveys` 787.
- **Silver (10 tables):** `silver_clients` 300, `silver_projects` 800, `silver_employees_scd2` 1,204, `silver_fx_rates_daily` 84, `silver_timesheets` 26,709, `silver_invoices` 4,402, `silver_expenses` 6,552, `silver_crm_events` 42,507, `silver_survey_responses` 746, `silver_survey_answers` 7,422.
- **Silver Quarantine (8 tables):** `timesheets` 6,342, `invoices` 43, `survey_answers` 38; `clients`, `projects`, `expenses`, `crm_events`, `survey_responses` all 0.
- **Gold + Comments (5 tables present on `2026-01-14`):** `gold_project_profitability` 800, `gold_department_finance` 42, `gold_client_engagement` 13,225, `gold_hr_enps_analytics` 87, `gold_survey_comments` 7,361 (`gold_employee_churn_features` begins on `2026-01-17`).
- **DQ Audit:** `dq/dq_audit_results` 1,475 total rows (`2026-01-14` Gold gate: 28 `PASS`, 1 `WARN`, 0 `FAIL`).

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
- **Container file permissions:** Airflow runs as UID `50000` while Spark workers run as UID `185`. The DAG prefixes `spark-submit` commands with `umask 000` and sets `spark.hadoop.fs.permissions.umask-mode=000` so Delta logs remain writable across containers. If a standalone `spark-master` run creates new table directories without `umask 000`, fix with `docker compose exec -u 0 spark-master chmod -R a+rwX /opt/workspace/lakehouse`.
- **Streamlit / DuckDB refresh:** DuckDB reads Delta tables directly via `delta_scan(...)`. If newly written Gold or DQ updates do not appear in the browser, click **Refresh data** in the sidebar or run `docker compose restart reporting`.
- **Corporate antivirus HTTPS inspection (Windows):** If `uv` or `pip` fails TLS verification behind Avast/corporate HTTPS scanning, pass `--system-certs` (e.g., `uvx --system-certs ruff check .`).
