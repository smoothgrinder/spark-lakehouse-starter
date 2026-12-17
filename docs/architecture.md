# Lakehouse Architecture Design Document

> **Instructions:** Complete each section below as you design and build your Medallion Lakehouse pipeline. Replace all `<!-- TODO: ... -->` placeholders with your concrete implementation choices, schema conventions, and Spark UI evidence. Refer to [`STUDENT_ASSIGNMENT.md`](./STUDENT_ASSIGNMENT.md) and [`SANITY_CHECKS.md`](./SANITY_CHECKS.md) for requirements.

---

## 1. System & Medallion Architecture Diagram

<!-- TODO: Expand this Mermaid diagram to reflect all 10 Bronze tables, your Silver cleansed & quarantine tables, the 5 Gold marts, DQ gates, Airflow orchestration, and the Streamlit/DuckDB reporting layer. -->

```mermaid
flowchart LR
    Landing["Landing Zone (./data/landing)"] --> Bronze["Bronze Layer (Delta - Raw)"]
    Bronze --> DQBronze{"DQ Bronze Gate"}
    DQBronze --> Silver["Silver Layer (Delta - Conformed)"]
    DQBronze --> Quarantine["Silver Quarantine (Delta)"]
    Silver --> DQSilver{"DQ Silver Gate"}
    DQSilver --> Gold["Gold Layer (5 Data Marts)"]
    DQSilver --> Audit["dq_audit_results (Delta)"]
    Gold --> DQGold{"DQ Gold Gate"}
    DQGold --> Reporting["Reporting Layer (Streamlit + DuckDB)"]
```

---

## 2. Storage Format & Partitioning Strategy

All tables are Delta Lake under `LAKEHOUSE_ROOT` (`./lakehouse` locally, `/opt/workspace/lakehouse` in
Docker, or an `s3a://` URI). Paths are built with `common/spark_session.join_path`, so the same code runs on
local disk and on MinIO/S3. Every write is keyed on the Airflow logical date (`--batch-date {{ ds }}`), so
re-running a date gives the same result and the 200-day backfill can be repeated safely.

| Layer | Path Pattern | Partition Column(s) | Write / Idempotency Strategy |
| :--- | :--- | :--- | :--- |
| **Bronze (Full Load)** | `lakehouse/bronze/<table>` | None | Overwrite snapshot |
| **Bronze (Daily Batch)** | `lakehouse/bronze/<table>` | `_batch_date` | Delta overwrite with `replaceWhere _batch_date = '<date>'` (`common/bronze_io.write_daily`); a missing source file is skipped, never written as an empty frame |
| **Silver (daily facts)**: `silver_timesheets`, `silver_invoices`, `silver_expenses`, `silver_fx_rates_daily`, `silver_crm_events`, `silver_survey_responses`, `silver_survey_answers` | `lakehouse/silver/<table>` | `_batch_date` | Only that day's Bronze partition is read and the day is replaced with `replaceWhere _batch_date = '<date>'` (`write_daily`); other days are untouched. A day with no Bronze rows (e.g. survey days outside a wave) is skipped, so a re-run can never blank an existing day. FX is the exception on the read side: it reads all Bronze history up to the date for LOCF, but still writes only the `batch_date` rows. |
| **Silver (rebuilt dimensions)**: `silver_clients`, `silver_projects`, `silver_employees_scd2` | `lakehouse/silver/<table>` | None | Full overwrite (`mode("overwrite")` + `overwriteSchema`). `clients` / `projects` are full snapshots in Bronze. SCD2 is rebuilt from all Bronze snapshots with `_batch_date <= batch_date` (section 3), so it is deterministic for a date, and a backfill run in date order reproduces each day's history. |
| **Silver Quarantine** | `lakehouse/silver_quarantine/<table>` | `_batch_date` | Same day-level replacement as the Silver table it belongs to (`write_daily`; `clients` uses the equivalent Delta delete of `_batch_date` + append). Rows keep the Bronze columns plus a `dq_reasons` array. |
| **Gold** (5 marts) | `lakehouse/gold/<table>` | None | **As-of rebuild:** each run reads Silver rows whose business date is `<= batch_date` (`work_date`, `issued_date`, `expense_date`, `event_date`, …) and fully overwrites the mart (`mode("overwrite")` + `overwriteSchema`). Every row carries `_as_of_date`, `_run_id`, `_gold_updated_at`. Re-running a date gives the identical table; running the holdout days in order just extends it. |
| **DQ Audit** | `lakehouse/dq/dq_audit_results` | `batch_date` | Delete `(batch_date, layer, table_name)` + append |

**Partition key: `_batch_date`, not the business date.** Bronze and Silver daily tables are partitioned by
the load date so a run touches exactly one partition and the `replaceWhere` predicate matches the
orchestration unit 1:1. `write_daily` rejects rows whose `_batch_date` differs from the run date, so a bug
can't write into another day. Late or back-dated business dates (e.g. an invoice issued on an earlier day)
stay in the partition of the day they arrived. Gold filters on the business date, so they still land
in the right month.

**Why Gold is rebuilt as of the date and not partitioned.**
- Several Gold metrics are cumulative or need full history: `labor_cost_to_date_eur` and budget burn in
  `gold_project_profitability` (window over all months of a project), month-level headcount and utilization
  in `gold_department_finance`, wave-level eNPS, and the point-in-time churn snapshot. A daily
  `replaceWhere` would have to recompute earlier months anyway when a late Silver row arrives.
- The marts are small: `gold_project_profitability` has 800 rows for days 1–14 and about one row per
  project and month after 200 days. A full rebuild takes seconds, and partitioning by month would only
  create many tiny files.
- DuckDB in the dashboard reads each mart with one `delta_scan`. Partition pruning would not help it.
- Because the input is filtered to `<= batch_date`, a past date can be re-run to reproduce what the mart
  looked like on that day (backfill and the idempotency re-run).

**Concurrency.** Gold and SCD2 overwrites read the whole Silver history. So the DAG runs backfill dates in
order (`max_active_runs=1` in `dags/medallion_daily_dag.py`), and two runs never overwrite the same table at the same time.

---

## 3. SCD Type 2 Design (`silver_employees_scd2`)

<!-- TODO: Document your SCD Type 2 design in detail:
1. Interval convention: Closed `[valid_from, valid_to]` vs. Half-open `[valid_from, valid_to)` and what sentinel value (e.g. `9999-12-31` or `NULL`) is used for `is_current = true`.
2. Tracked attributes (`department`, `role`, `hourly_rate_eur`, `is_active`, `termination_date`, `churn_type`).
3. How consecutive snapshots without attribute changes are collapsed or skipped.
4. Exact point-in-time join predicate used in `gold_project_profitability` when joining `silver_timesheets` on `work_date`.
-->

Job: `spark_jobs/silver/transform_employees_scd2.py` → `lakehouse/silver/silver_employees_scd2`.

- **Interval Convention:** Half-open `[valid_from, valid_to)`. `valid_to` of a version equals `valid_from` of the next version of the same employee, so intervals are contiguous with no gaps and no overlaps.
- **Open-End Sentinel:** `valid_to = 9999-12-31` and `is_current = true` for the latest version (no `NULL` end dates, so range predicates need no `COALESCE`).
- **Tracked attributes:** `department`, `role`, `hourly_rate_eur`, `is_active`, `termination_date`, `churn_type`. A SHA-256 `record_hash` over these columns (NULL encoded as `<NULL>`) is compared with the previous daily snapshot of the same `emp_id` (`lag` over `snapshot_date`). Profiling of the 200 dev days showed no other attribute (`seniority_level`, `work_mode`, `manager_id`, …) ever changes, so nothing is lost by tracking only these.
- **Collapsing unchanged snapshots:** only snapshots where the hash differs from the previous day start a new version; unchanged days are folded into the open version. `last_seen_date` records the last snapshot that confirmed the version; `version_number` counts versions per employee. 200 days × 1,200 employees (240,000 snapshot rows) collapse to 1,399 versions (max 3 per employee).
- **Effective date:** `snapshot_date` (falls back to `_batch_date`). The first version starts at the employee's first snapshot (2026-01-01), not `hire_date`, because history before the first snapshot is unknown.
- **Load strategy:** the table is rebuilt from all Bronze snapshots with `_batch_date <= batch_date` and overwritten. This is deterministic, so re-running a date gives an identical table, and a backfill in date order reproduces the state as of each day. Run backfills sequentially (`max_active_runs=1`). Data size is small (≈1,200 rows per day), so a full rebuild costs seconds.
- **Hard DQ checks (ERROR):** non-null `emp_id` / `valid_from`, unique `(emp_id, valid_from)`, no overlap or gap between consecutive versions, exactly one `is_current` per employee, every employee in the latest snapshot present.
- **Point-in-Time Join Condition:**
  ```sql
  ts.emp_id = emp.emp_id
  AND ts.work_date >= emp.valid_from
  AND ts.work_date <  emp.valid_to
  ```

---

## 3b. Finance Silver Design (`silver_fx_rates_daily`, `silver_invoices`, `silver_expenses`)

Jobs: `spark_jobs/silver/transform_fx_rates.py`, then `spark_jobs/silver/transform_invoices_expenses.py`
(same `batch_date`; invoices also need `silver_projects`). All three tables are partitioned by
`_batch_date` and written with `bronze_io.write_daily` (`replaceWhere`), so a re-run replaces only that day.

**FX calendar spine + LOCF.** `fx_rates` arrive on weekdays only, but invoices and expenses are booked
every day.
- The job reads all Bronze FX rows up to `batch_date` and builds a spine from the first `rate_date` to
  `batch_date` (`F.sequence` + `explode`), cross-joined with the 6 pairs.
- It left-joins the observed rates and forward-fills with
  `F.last("rate", ignorenulls=True).over(Window.partitionBy(pair).orderBy(rate_date).rowsBetween(unboundedPreceding, 0))`.
- Reading history is what lets a weekend batch, which has no Bronze file, take Friday's rate.
- Only the `batch_date` row per pair is written. `is_filled` marks carried-forward rates and
  `source_rate_date` the business day they come from.
- Bronze duplicates per (date, pair) prefer a non-NULL rate, then the latest `_ingested_at`.

**FX conversion.** `amount_eur = round(amount × rate, 2)` using the `silver_fx_rates_daily` row with
`currency_to = 'EUR'` on the document date (`issued_date` for invoices, `expense_date` for expenses).
EUR rows use rate `1.0` (`fx_rate_to_eur`). A missing rate leaves `amount_eur` NULL, and the ERROR
check `zero_null_amount_eur` then fails the task.

**Invoices.**
- **Dates.** `issued_at` / `paid_at` are parsed by pattern: `^\d{4}-\d{2}-\d{2}$` → `yyyy-MM-dd`,
  `^\d{2}\.\d{2}\.\d{4}$` → `dd.MM.yyyy`. The format is never guessed, because 2,707 European dates
  have day ≤ 12. The raw strings are kept next to `issued_date` / `paid_date`.
- **Unpaid.** `paid_at = NULL` is a valid unpaid invoice (`is_paid = false`).
- **Credit notes.** Negative amounts are valid credit notes (`is_credit_note = amount < 0`).
  `amount_eur` and `net_amount_eur` keep the sign, so `SUM(net_amount_eur)` is net revenue.
- **Orphans.** Project ids missing from `silver_projects` (found with a `left_anti` join, falling back
  to `bronze/projects` if Silver is absent) are quarantined as `orphan_project_id`.

**Expenses.** Dedup by `exp_id` (section 4). `expense_date` is cast to `DATE`, and the 7 categories
are kept as delivered (an unknown category is quarantined).

---

## 4. Near-Duplicate Tie-Breaker Policy

<!-- TODO: Document your deterministic tie-breaker rule (`Window.partitionBy(id).orderBy(...)`) for resolving exact and near-duplicates in `timesheets` (`ts_id`), `expenses` (`exp_id`), and `employee_surveys` (`survey_id`). Explain why it is deterministic across re-runs. -->

| Dataset | Business Key | Tie-Breaker Ordering Rule | Rationale |
| :--- | :--- | :--- | :--- |
| `timesheets` | `ts_id` | `Window.partitionBy("ts_id").orderBy(hours ASC NULLS LAST, project_id ASC NULLS LAST, _ingested_at DESC)`, keep `row_number = 1`, within one `_batch_date` | Profiling (200 days): duplicates never cross daily files, copies differ only in `hours`, and in all 23,057 near-duplicate groups the original (first row in the file) has the lowest `hours`. The rule is a pure function of row values, so it is identical across re-runs. Dedup runs before quarantine; `_duplicate_count` keeps the number of raw copies. |
| `expenses` | `exp_id` | `Window.partitionBy("exp_id").orderBy(amount ASC NULLS LAST, _ingested_at DESC, department, category, currency)`, keep `row_number = 1`, within one `_batch_date` | Profiling (200 days, `docs/FINANCE_PROFILING.md`): 9,003 duplicated ids, never across daily files; 4,383 are exact repeats and 4,620 differ only in `amount`. In all 4,620 near-duplicate groups the original (first row in the file) has the lowest `amount` and never the highest, so the rule reproduces "keep the first copy" from Bronze columns only (Bronze keeps no row order). Pure function of row values, so identical across re-runs. Dropped copies are counted in `_duplicate_count`, not quarantined. |
| `employee_surveys` | `survey_id` | <!-- TODO --> | <!-- TODO --> |
| `crm_events` | `event_id` | `_ingested_at DESC, timestamp DESC NULLS LAST, client_id ASC, event_type ASC, payload ASC` | Deterministically selects the latest ingested copy across re-runs. |

---

## 5. Spark Shuffle Skew Analysis (`crm_events` — `VIP_CORP_001`)

`VIP_CORP_001` accounts for roughly **45%** of all `crm_events` rows (`19,151` of `42,507` events in Days 1–14), causing severe skew during distributed shuffle joins against `silver_clients`.

- **Implementation (`spark_jobs/silver/transform_crm_events.py`):**
  - **Optimized (`--skew-strategy broadcast`, default):** Broadcasts the small `silver_clients` dimension (~300 rows) via `F.broadcast(dim_df)`, eliminating the shuffle of `crm_events` on `client_id` altogether.
  - **Alternative distributed mitigation (`--skew-strategy salted`):** Salts `client_id` with `pmod(monotonically_increasing_id(), 16)` on `crm_events` and explodes `silver_clients` across `0..15` (`SALT_BUCKETS = 16`), splitting `VIP_CORP_001` evenly across 16 join partitions when dimension broadcast is not feasible.
  - **Baseline for comparison (`--skew-strategy baseline`):** Sets `spark.sql.autoBroadcastJoinThreshold = -1`, disables AQE (`spark.sql.adaptive.enabled = false`, `spark.sql.adaptive.skewJoin.enabled = false`), and forces a Sort-Merge Join (`hint("merge")`).

<!-- TODO: After running Days 1-14 in Docker (`docs/evidence/README.md`), replace the pending cells below with observed Spark History Server metrics (`http://localhost:18080`) and screenshot links. -->

### Before vs. After Skew Mitigation Metrics

| Metric | Unoptimized (Skewed Shuffle Join) | Optimized (`broadcast`) |
| :--- | :---: | :---: |
| **Strategy / Config** | Sort-Merge Join (`autoBroadcastJoinThreshold=-1`, AQE off) | Broadcast Hash Join (`F.broadcast(silver_clients)`) |
| **Stage Duration** | <!-- TODO: capture from Spark UI --> | <!-- TODO: capture from Spark UI --> |
| **Max Task Duration vs. Median** | <!-- TODO: capture from Spark UI --> | <!-- TODO: capture from Spark UI --> |
| **Max Shuffle Read Size per Task** | <!-- TODO: capture from Spark UI --> | <!-- TODO: capture from Spark UI --> |
| **Spill (Memory / Disk)** | <!-- TODO: capture from Spark UI --> | <!-- TODO: capture from Spark UI --> |

### Spark UI Screenshots

- **Baseline (Skewed):** `docs/evidence/crm_skew_baseline_stage.png` *(pending capture during Docker run)*
- **Optimized:** `docs/evidence/crm_skew_optimized_stage.png` *(pending capture during Docker run)*

---

## 6. Data Quality & Quarantine Architecture

<!-- TODO: List all Hard (`severity = ERROR`) and Soft (`severity = WARN`) checks implemented across Bronze, Silver, and Gold, along with quarantine routing rules and threshold justifications. -->

| Layer | Table | Check Name | Severity | Rule / Threshold | Action on Failure |
| :--- | :--- | :--- | :---: | :--- | :--- |
| Silver | `silver_clients` | `not_null_client_id` | `ERROR` | `client_id IS NOT NULL` (Reference sample) | Fail task |
| Silver | `silver_employees_scd2` | `not_null_emp_id`, `not_null_valid_from` | `ERROR` | Keys are never NULL | Fail task |
| Silver | `silver_employees_scd2` | `unique_emp_id_valid_from` | `ERROR` | `(emp_id, valid_from)` unique | Fail task |
| Silver | `silver_employees_scd2` | `scd2_no_overlap_no_gap` | `ERROR` | `valid_from < valid_to` and `valid_to` = next `valid_from` | Fail task |
| Silver | `silver_employees_scd2` | `scd2_one_current_per_emp` | `ERROR` | Exactly one `is_current = true` per `emp_id` | Fail task |
| Silver | `silver_employees_scd2` | `scd2_covers_latest_snapshot` | `ERROR` | Every `emp_id` of the latest Bronze snapshot has a version | Fail task |
| Silver | `silver_timesheets` | `not_null_ts_id`, `unique_ts_id` | `ERROR` | Valid rows have a unique, non-NULL `ts_id` | Fail task |
| Silver | `silver_timesheets` | `row_reconciliation` | `ERROR` | valid + quarantined = distinct `ts_id` in Bronze for the batch (no silent loss) | Fail task |
| Silver | `silver_timesheets` | `quarantine_ratio` | `WARN` | Quarantined / (valid + quarantined) > 8% | Log, continue |
| Silver | `silver_timesheets` | `duplicate_rate` | `WARN` | Duplicate rows removed / Bronze rows > 10% | Log, continue |
| Silver | `silver_timesheets` | `quarantine_<reason>` (7 checks) | `WARN` | Count per reason > 0: `missing_ts_id`, `missing_project_id`, `missing_hours`, `hours_non_positive`, `hours_over_24`, `unknown_employee`, `work_after_termination` (zombie timesheets, point-in-time against SCD2) | Row to `silver_quarantine/timesheets` with `dq_reasons`, continue |
| Silver | `silver_fx_rates_daily` | `non_empty_partition`, `not_null_rate` | `ERROR` | Every calendar day has rows (weekends filled by LOCF), no NULL rate | Fail task |
| Silver | `silver_fx_rates_daily` | `rate_positive`, `unique_rate_date_pair`, `all_pairs_present` | `ERROR` | `rate > 0`; one row per `(rate_date, currency_from, currency_to)`; all pairs seen in Bronze present | Fail task |
| Silver | `silver_fx_rates_daily` | `stale_rate` | `WARN` | Rate carried forward > 4 days (Fri → Mon is 3; a 1-day holiday next to a weekend is 4) | Log, continue |
| Silver | `silver_invoices`, `silver_expenses` | `not_null_<id>`, `unique_<id>` | `ERROR` | Valid rows have a unique, non-NULL `inv_id` / `exp_id` | Fail task |
| Silver | `silver_invoices`, `silver_expenses` | `zero_null_amount_eur` | `ERROR` | No valid row without an EUR amount after FX conversion | Fail task |
| Silver | `silver_invoices`, `silver_expenses` | `row_reconciliation` | `ERROR` | valid + quarantined = distinct ids in Bronze for the batch | Fail task |
| Silver | `silver_invoices`, `silver_expenses` | `quarantine_ratio` | `WARN` | Quarantined / (valid + quarantined) > 8% (orphan rate on dev data is ~1%) | Log, continue |
| Silver | `silver_invoices`, `silver_expenses` | `duplicate_rate` | `WARN` | Duplicate rows removed / Bronze rows > 10% (expenses average ~9% on dev data, so some days warn) | Log, continue |
| Silver | `silver_invoices` | `quarantine_<reason>` (9 checks) | `WARN` | `missing_inv_id`, `missing_client_id`, `missing_project_id`, `orphan_project_id`, `missing_amount`, `unknown_currency`, `unparsable_issued_at`, `unparsable_paid_at`, `paid_before_issued` | Row to `silver_quarantine/invoices` with `dq_reasons`, continue |
| Silver | `silver_expenses` | `quarantine_<reason>` (7 checks) | `WARN` | `missing_exp_id`, `missing_department`, `unknown_category`, `missing_amount`, `amount_non_positive`, `unknown_currency`, `unparsable_expense_date` | Row to `silver_quarantine/expenses` with `dq_reasons`, continue |
| Silver | `silver_projects` | `not_null_project_id`, `unique_project_id`, `row_reconciliation` | `ERROR` | Unique non-NULL key; valid + quarantined + duplicates removed = Bronze rows | Fail task |
| Silver | `silver_projects` | `quarantine_ratio` + `quarantine_<reason>` (5 checks) | `WARN` | Ratio > 1%; reasons `missing_project_id`, `missing_client_id`, `invalid_status`, `invalid_budget` (NULL or <= 0), `unknown_client` (not in `silver_clients`) | Row to `silver_quarantine/projects` with `dq_reasons`, continue |
| <!-- TODO --> | <!-- TODO --> | <!-- TODO --> | <!-- TODO --> | <!-- TODO --> | <!-- TODO --> |

---

## 7. Orchestration & Reporting Layer Design

<!-- TODO: Summarize your Airflow DAG schedule, task dependencies, retry/timeout policies, Gold mart refresh pattern, and how DuckDB reads Delta tables in Streamlit. -->
