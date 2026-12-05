# Operations Runbook

> Team **Terabyte Me**. Verified commands, backfill procedure, idempotency proof and every
> problem we hit (with the fix). Windows/PowerShell: **run one command per line** and start every
> new terminal with `cd $HOME\spark-lakehouse-starter`.

---

## 1. Prerequisites & Environment Setup

- **Required:** Docker Desktop (with Docker Compose v2), Git.
- **Optional (local lint, reporting tests):** [`uv`](https://docs.astral.sh/uv/) (Python 3.11–3.12).
- **Hardware:** the stack runs on a laptop (verified on a Windows laptop with WSL 2). Keep it on the
  charger and awake during long Airflow runs (see §7).

1. Create your local environment file from the template:
   ```bash
   cp .env.example .env          # PowerShell: copy .env.example .env
   ```
   In `.env` fill in the five `R2_*` values from the instructor (Teams, `scrts_bucket.txt`) and keep:
   - `R2_PREFIX=course-2026/archives` (the manifest and the archive are in `archives/`);
   - `AIRFLOW_UID=185` (Airflow must run as the same user as Spark, see §7).

   **Never commit `.env`** (Gitleaks runs in CI).

2. Build and start the local stack:
   ```bash
   docker compose up -d --build
   ```
   To include the optional local **MinIO** S3-compatible object store:
   ```bash
   docker compose --profile minio up -d --build
   ```

3. Verify all services are healthy and the tests pass:
   ```bash
   docker compose ps
   docker compose run --rm spark-master pytest -v
   ```

---

## 2. Downloading & Verifying the Landing Dataset

The downloader reads `MANIFEST.sha256` under `R2_PREFIX`, downloads and SHA-256-verifies the ZIP
archive and extracts the 200-day dataset (`2026-01-01` – `2026-07-19`) into `./data/landing`.

### Windows (PowerShell)
```powershell
powershell -ExecutionPolicy Bypass -File .\scripts\download_data.ps1
powershell -ExecutionPolicy Bypass -File .\scripts\download_data.ps1 -VerifyOnly
```
(`-ExecutionPolicy Bypass` avoids "running scripts is disabled on this system". Add `-Force` to re-download.)

### macOS / Linux / Git Bash
```bash
./scripts/download_data.sh
./scripts/download_data.sh --verify-only
```

### Inside the Spark Container (no local Python/uv required)
```bash
docker compose run --rm spark-master python3 /opt/workspace/scripts/download_data.py
```

Expected: `[SHA-256 OK] landing_dev_days_01_200.zip` and 10 dataset folders. `fx_rates` has **142**
partitions (weekdays only) and `employee_surveys` **16** (pulse waves only).

---

## 3. Running Individual PySpark Jobs

All jobs run inside `spark-master` against the local cluster. Every job takes
`--batch-date YYYY-MM-DD` (and `--run-id`). Bronze and HR Silver jobs also accept `--end-date`
(inclusive), which processes a whole range in one Spark session. That is much faster than one
run per day and gives the same result. Bronze ranges are processed in chunks of 31 days
(`--chunk-days`): per chunk every daily table gets ONE Delta write
(`replaceWhere _batch_date IN (...)`), the checks run per day on the cached chunk and the audit
is written once. Tests prove the result equals day-by-day ingestion
(`test_range_backfill_matches_day_by_day_and_is_idempotent`).

### 3.1 Bronze (all 10 datasets)
```bash
# full loads (clients, projects, survey_questions) – one date is enough
docker compose exec spark-master spark-submit --master spark://spark-master:7077 /opt/workspace/spark_jobs/bronze/ingest_clients.py --batch-date 2026-01-14
docker compose exec spark-master spark-submit --master spark://spark-master:7077 /opt/workspace/spark_jobs/bronze/ingest_reference.py --batch-date 2026-01-14
# daily datasets – days 1-14 in one call each
docker compose exec spark-master spark-submit --master spark://spark-master:7077 /opt/workspace/spark_jobs/bronze/ingest_hr.py --batch-date 2026-01-01 --end-date 2026-01-14
docker compose exec spark-master spark-submit --master spark://spark-master:7077 /opt/workspace/spark_jobs/bronze/ingest_finance.py --batch-date 2026-01-01 --end-date 2026-01-14
docker compose exec spark-master spark-submit --master spark://spark-master:7077 /opt/workspace/spark_jobs/bronze/ingest_crm_surveys.py --batch-date 2026-01-01 --end-date 2026-01-14
# compare with docs/SANITY_CHECKS.md v0.3.1 -> must print "RESULT: ALL OK"
docker compose exec spark-master spark-submit --master spark://spark-master:7077 /opt/workspace/scripts/check_bronze_counts.py
```
Each job prints one line per day, e.g. `[bronze] batch_date=2026-01-14: fx_rates=6, invoices=405, expenses=672`.
These are expected:
- `fx_rates=0` on Saturdays/Sundays (2026-01-03, -04, -10, -11);
- `employee_surveys=0` outside the pulse waves;
- `[DQ WARN] ... duplicate_rate_...` lines (planted duplicates).

**Measured on a 2-core laptop (days 1-14, before chunking):** `ingest_hr` ≈ 13 min,
`ingest_finance` ≈ 20 min, `ingest_crm_surveys` ≈ 18 min; full loads ≈ 1–2 min each.

**Full 200-day backfill (chunked, 4 Dec 2026):**
```bash
# -e SPARK_EVENT_LOG_DIR= switches the Spark event log off for long backfills (see §7)
docker compose exec -e SPARK_EVENT_LOG_DIR= spark-master spark-submit --master spark://spark-master:7077 /opt/workspace/spark_jobs/bronze/ingest_finance.py --batch-date 2026-01-01 --end-date 2026-07-19
docker compose exec -e SPARK_EVENT_LOG_DIR= spark-master spark-submit --master spark://spark-master:7077 /opt/workspace/spark_jobs/bronze/ingest_hr.py --batch-date 2026-01-01 --end-date 2026-07-19
docker compose exec -e SPARK_EVENT_LOG_DIR= spark-master spark-submit --master spark://spark-master:7077 /opt/workspace/spark_jobs/bronze/ingest_crm_surveys.py --batch-date 2026-01-01 --end-date 2026-07-19
docker compose exec -e SPARK_EVENT_LOG_DIR= spark-master spark-submit --master spark://spark-master:7077 /opt/workspace/scripts/check_bronze_counts.py --start 2026-01-01 --end 2026-07-19
```
- one 31-day chunk ≈ 5–6 min (`ingest_finance` 2026-01: 6.1 min), each chunk prints
  `[bronze] chunk <from> .. <to> done (31 days)`;
- finance Feb–Jul + HR Apr–Jul + CRM/surveys 200 days + the 200-day check: **83 min**
  (09:42 → 11:05), result `RESULT: ALL OK`, Bronze audit **4,522 PASS / 400 WARN / 0 FAIL**;
- the same work day-by-day (before chunking) slowed down to ≈ 5 min per day after ~100 days
  (≈ 8.7 h for 84 HR days), see troubleshooting.

### 3.2 Silver
Order: dimensions and FX first, then facts.
```bash
docker compose exec spark-master spark-submit --master spark://spark-master:7077 /opt/workspace/spark_jobs/silver/transform_clients.py --batch-date 2026-01-14
docker compose exec spark-master spark-submit --master spark://spark-master:7077 /opt/workspace/spark_jobs/silver/transform_fx_rates.py --batch-date 2026-01-14
docker compose exec spark-master spark-submit --master spark://spark-master:7077 /opt/workspace/spark_jobs/silver/transform_crm_events.py --batch-date 2026-01-14
docker compose exec spark-master spark-submit --master spark://spark-master:7077 /opt/workspace/spark_jobs/silver/transform_surveys.py --batch-date 2026-01-14
```
- `transform_fx_rates` rebuilds the whole table up to `--batch-date` (days 1-14: 84 rows, 0 NULL).
- `transform_crm_events` and `transform_surveys` process one day per call. Loop over the days or use Airflow (§4).
- `transform_crm_events --skew-strategy baseline` runs the skewed join for the comparison in `docs/skew_evidence.md`.

#### HR Silver jobs (`silver_employees_scd2`, `silver_timesheets`)
Bronze `employees` and `timesheets` must exist for the range. Always run the SCD2 job
first (timesheets read the current termination dates from it). `--end-date` processes
every day of an inclusive range in one Spark session, with the same result as one run per day.

```bash
docker compose exec spark-master spark-submit --master spark://spark-master:7077 \
  /opt/workspace/spark_jobs/silver/transform_employees_scd2.py \
  --batch-date 2026-01-01 --end-date 2026-01-14
docker compose exec spark-master spark-submit --master spark://spark-master:7077 \
  /opt/workspace/spark_jobs/silver/transform_timesheets.py \
  --batch-date 2026-01-01 --end-date 2026-01-14
# compare with docs/SANITY_CHECKS.md -> must print "RESULT: ALL OK"
docker compose exec spark-master spark-submit --master spark://spark-master:7077 \
  /opt/workspace/scripts/check_silver_hr_counts.py
```
For the 200-day backfill use `--end-date 2026-07-19` for both jobs and
`check_silver_hr_counts.py --start 2026-01-01 --end 2026-07-19`.
`silver_employees_scd2` is rebuilt "as of" the processed `batch_date`: re-running an older
day alone rebuilds the history up to that day, so finish a manual re-run with the latest day.

#### Finance Silver job (`silver_projects`, `silver_invoices`, `silver_expenses`)
Needs `silver_fx_rates_daily` up to the last processed day, so run `transform_fx_rates` first.
```bash
docker compose exec spark-master spark-submit --master spark://spark-master:7077 \
  /opt/workspace/spark_jobs/silver/transform_fx_rates.py --batch-date 2026-01-14
docker compose exec -e SPARK_EVENT_LOG_DIR= spark-master spark-submit --master spark://spark-master:7077 \
  /opt/workspace/spark_jobs/silver/transform_invoices_expenses.py \
  --batch-date 2026-01-01 --end-date 2026-01-14
# compare with docs/SANITY_CHECKS.md -> must print "RESULT: ALL OK"
docker compose exec spark-master spark-submit --master spark://spark-master:7077 \
  /opt/workspace/scripts/check_silver_finance_counts.py
```
The range is processed day by day (about 10-12 min per day on a 2-core laptop, days 1-14 about 2.5 h), so run it when the PC can stay on.

### 3.2.1 Gold
Gold marts are rebuilt from Silver (`_batch_date <= --batch-date`) and overwritten, so one call
with the last day is enough. Each mart writes its `gold` audit rows; then run the Gold gate.
```bash
docker compose exec spark-master spark-submit --master spark://spark-master:7077 \
  /opt/workspace/spark_jobs/gold/build_department_finance.py --batch-date 2026-01-14
docker compose exec spark-master spark-submit --master spark://spark-master:7077 \
  /opt/workspace/spark_jobs/gold/build_survey_comment_sentiment.py --batch-date 2026-01-14
docker compose exec spark-master spark-submit --master spark://spark-master:7077 \
  /opt/workspace/dq/gate.py --layer gold --batch-date 2026-01-14 \
  --tables gold_department_finance,gold_survey_comment_sentiment
```
`build_department_finance` prints `[gold] gold_department_finance batch_date=...: rows=...,
expenses=..., departments=..., months=...`; `expenses` must equal the number of
`silver_expenses` rows up to the batch date (reconciliation check).

### 3.3 DQ layer gate (manually)
```bash
docker compose exec spark-master spark-submit --master spark://spark-master:7077 /opt/workspace/dq/gate.py --layer silver --batch-date 2026-01-02 --tables silver_clients,silver_employees_scd2
```
Prints `DQ gate layer=... batch_date=...: X PASS, Y WARN, Z FAIL`. Without `--tables`, all tables
of the layer are required (`dq/gate.py` `REQUIRED_TABLES`). The Bronze gate for a day needs
audits of **all 10** Bronze tables **for that day**, including the full loads. Airflow does this
automatically. By hand, run `ingest_clients` and `ingest_reference` for the same date first.

### 3.4 Tests and lint
```bash
docker compose run --rm spark-master pytest -v          # PySpark + DQ + downloader tests
uv run pytest tests/test_reporting_dq_health.py -v      # reporting tests (not mounted in the Spark container)
uv run ruff check .
uv run ruff format --check .
```

---

## 4. Daily Runs & Historical Backfills (Airflow)

1. Open `http://localhost:8080` (`admin` / `admin`) → `medallion_daily_pipeline` → **unpause**.
   The scheduler immediately creates a run for the latest calendar day (December 2026). It
   **correctly fails at `sense_landing_files`**, because the dataset has no files for that day.
   Ignore it, or keep the DAG paused between test runs.
2. Trigger a real data day (verified syntax):
   ```bash
   docker compose exec airflow-scheduler airflow dags trigger medallion_daily_pipeline -e 2026-01-02T00:00:00
   ```
3. Backfill a range (one DAG run per day, `max_active_runs=1`; the CLI process stays busy until the range is done):
   ```bash
   docker compose exec airflow-scheduler airflow dags backfill medallion_daily_pipeline -s 2026-01-05 -e 2026-01-07
   ```
4. **Pause the DAG** again when you are done.

**Measured durations (2-core laptop, 3 Dec 2026):** one full DAG run (5 Bronze jobs, Bronze
gate, 3 Silver jobs, Silver gate) ≈ 25–55 min per logical day. Each task is a separate Spark
application, and at most 2 run at once. For large ranges (14 or 200 days) use the chunked
`--end-date` CLI of §3.1 (all 200 days of Bronze in about 1.5 h). Use Airflow runs for single
days, re-runs and the holdout.

### 4.1 Holdout procedure (70 days, 2026-07-20 – 2026-09-27)
1. Put the new daily partitions into `./data/landing/<dataset>/date=YYYY-MM-DD/`. The holdout has
   70 daily partitions of `employees`, `timesheets`, `invoices`, `expenses`, `crm_events`,
   50 weekday partitions of `fx_rates` and **0** of `employee_surveys`.
2. Either run the DAG per day (`airflow dags backfill ... -s 2026-07-20 -e 2026-09-27`) or run the
   Bronze CLI with `--batch-date 2026-07-20 --end-date 2026-09-27`, then the Silver/Gold jobs.
3. Weekend days pass without FX files. Days without surveys pass with 0 rows. Re-running any
   day replaces only that day (§5).

---

## 5. Idempotency Verification Procedure

**Principle:**
- daily tables replace only their `_batch_date` partition (`replaceWhere`);
- rebuilt tables (SCD2, FX, dimensions, Gold) are fully recomputed and overwritten;
- quarantine tables delete the day's partition and append;
- the audit deletes `(batch_date, layer, table_name)` and appends.

A re-run therefore cannot duplicate rows.

**Verified on real data (3 Dec 2026), Bronze days 1-14:**
1. Ran all 5 Bronze jobs for 2026-01-01 … 2026-01-14 (§3.1) → `check_bronze_counts.py`: `RESULT: ALL OK`, Bronze audit **338 PASS / 30 WARN / 0 FAIL**.
2. Re-ran `ingest_hr` and `ingest_finance` for the same 14 days.
3. `check_bronze_counts.py` again: **identical** 25 metrics (`RESULT: ALL OK`) and **identical** audit (338 / 30 / 0). Job output identical too (e.g. 2026-01-14: `fx_rates=6, invoices=405, expenses=672`).

4. Third check after the Airflow runs for 2026-01-02, 2026-01-03 and 2026-01-05 had rewritten
   those Bronze partitions again: the 25 metrics are still identical (`RESULT: ALL OK`), the audit
   shows **374 PASS / 30 WARN / 0 FAIL**. The +36 PASS rows are expected and are not duplicates:
   Airflow also ran `ingest_clients` and `ingest_reference` for those 3 batch dates, which adds
   3 reference tables (clients, projects, survey_questions) x 4 standard Bronze checks x 3 dates.
   The WARN count (30) and FAIL count (0) did not change.

5. **Full 200 days (4 Dec 2026)** with the chunked backfill, partly over days that already
   existed (days 1-31 of finance, days 1-14 of CRM, April of HR were written twice):
   `check_bronze_counts.py --start 2026-01-01 --end 2026-07-19` → `RESULT: ALL OK`, audit
   **4,522 PASS / 400 WARN / 0 FAIL**. Partitions: 200 × `employees`, `timesheets`, `invoices`,
   `expenses`, `crm_events`; 142 × `fx_rates` (weekdays); 16 × `employee_surveys` (2 waves).
   Evidence: `docs/img/bronze_200d_backfill_all_ok.png`.

Evidence: `docs/img/bronze_idempotency_rerun.png` (step 4). Every Silver job also has a unit test that
runs it twice and compares the counts (`tests/test_silver_*.py`). Airflow retries are safe for
the same reason: on 3 Dec, `ingest_hr` was killed and re-executed for 2026-01-03 without
duplicating rows.

**Procedure for any layer:**
```bash
# 1. run the job(s) for a day, e.g. 2026-01-05, then record counts
docker compose exec spark-master spark-submit --master spark://spark-master:7077 /opt/workspace/scripts/check_bronze_counts.py
docker compose exec spark-master spark-submit --master spark://spark-master:7077 /opt/workspace/scripts/check_silver_hr_counts.py
# 2. run exactly the same job(s) for the same day again
# 3. run the count scripts again: every number must be identical; View 4 (Streamlit) shows the same audit totals
```

---

## 6. Service Web UIs

| Service | URL | Notes |
| :--- | :--- | :--- |
| **Apache Airflow** | `http://localhost:8080` | Default login: `admin` / `admin` |
| **Spark Master UI** | `http://localhost:8081` | Cluster workers & active applications |
| **Spark Worker UI** | `http://localhost:8082` | Worker executors & logs |
| **Spark History Server** | `http://localhost:18080` | Completed job stages & skew inspection |
| **Streamlit Reporting App** | `http://localhost:8501` | Reads Gold & DQ tables via DuckDB (`docker compose restart reporting` after code changes) |
| **MinIO Console** *(optional profile)* | `http://localhost:9001` | Default login: `minioadmin` / `minioadmin` |

---

## 7. Troubleshooting & Resetting State

| Symptom | Cause | Fix |
| :--- | :--- | :--- |
| `download_data` → `NoSuchKey` for `course-2026/landing_dev_days_01_200.zip` | archive is in `course-2026/archives/` | `R2_PREFIX=course-2026/archives` in `.env` |
| "running scripts is disabled on this system" | Windows execution policy | `powershell -ExecutionPolicy Bypass -File .\scripts\download_data.ps1` |
| `spark-submit: executable file not found in $PATH` | starter Dockerfile did not add Spark to PATH | fixed in `docker/spark/Dockerfile` (`ENV PATH="/opt/spark/bin:${PATH}"`); rebuild with `docker compose up -d --build spark-master spark-worker spark-history` |
| Airflow task: `FileNotFoundException ... spark-events ... (Permission denied)` | Airflow (UID 50000) and Spark (UID 185) write to the same `./lakehouse` | `AIRFLOW_UID=185`; once: `docker compose exec -u root airflow-scheduler chown -R 185:0 /opt/airflow/logs /opt/workspace/lakehouse`, then `docker compose up -d airflow-webserver airflow-scheduler`; check `docker compose exec airflow-scheduler id` → `uid=185` |
| Task killed: "Task did not emit heartbeat within time limit (300 seconds)" | busy Spark driver in the Airflow container on a 2-core laptop (on battery, many apps open) | heartbeat tolerance 900 s in `docker-compose.yml`; verify `docker compose exec airflow-scheduler airflow config get-value scheduler scheduler_zombie_task_threshold` → `900`. Retries recover the task; keep the laptop on the charger |
| DAG run for a December date fails at `sense_landing_files` | no landing files for that day (correct behaviour) | ignore, or keep the DAG paused between tests |
| `dq_bronze_gate` fails with `audit_present` for `clients`/`projects`/`survey_questions` when run by hand | full loads were ingested for a different `batch_date` | run `ingest_clients` and `ingest_reference` for the same date (Airflow does it automatically) |
| `git` → "not a git repository" | new PowerShell window starts in `C:\Windows\system32` | `cd $HOME\spark-lakehouse-starter` |
| `pytest: error: ... ignored explicit argument 'docker'` / `git add` silently skipped | two commands pasted on one line | one command per line; check `git status` before committing |
| PR form shows `base repository: smoothgrinder/...` | GitHub defaults to the upstream repo for forks | open `https://github.com/Janvetesnik/spark-lakehouse-starter/compare/main...<branch>` |
| PR shows `Checks 0` | Actions disabled in a new fork, or CI not started yet | enable workflows in the fork's **Actions** tab; push an empty commit if needed |
| Ruff `W292 No newline at end of file` | pasting into an editor dropped the newline | `uv run ruff format <file>` |
| `ps: command not found` in Airflow logs; `CRLF will be replaced by LF` | harmless messages | ignore |
| Streamlit does not show code changes | the app caches modules | `docker compose restart reporting` |
| Long Bronze backfill gets slower every day (≈ 5 min/day after ~100 days) | day-by-day mode: 3–9 Delta commits per day, each lists the growing `_delta_log` over the Windows bind mount; plus a huge Spark event log and INFO console output | chunked `--end-date` mode (one write per table and 31-day chunk, WARN log level) and `-e SPARK_EVENT_LOG_DIR=`; 200 days in ≈ 1.5 h instead of > 1 day |
| Need to stop a long run | — | `Ctrl+C` (several times for `;`-chained commands). Committed days stay valid (atomic Delta commits); restart from the first unfinished chunk, overlapping days are simply rewritten |

- **Clean Lakehouse Outputs (keep downloaded `./data/landing`):**
  ```bash
  rm -rf ./lakehouse/*
  ```
- **Full Stack Reset (wipes Airflow Postgres metadata database):**
  ```bash
  docker compose down -v
  docker compose up -d --build
  ```
