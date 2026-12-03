# Silver Handoff (for your Claude Code)

Read `CLAUDE.md`, `docs/SILVER_PLAN.md`, `docs/STUDENT_ASSIGNMENT.md` §3 and §4.2.B, and
`docs/SANITY_CHECKS.md` §1.B first. Work only in your own file(s); don't touch teammates' deliverables.

## Before you start
Bronze has to be on `main` (see `SILVER_PLAN.md` Step 0). Then:
```bash
git checkout main && git pull
git checkout -b feat/silver-<domain>
# Build the Bronze tables you read, for days 1-14 (Docker):
for d in 2026-01-{01..14}; do docker compose exec spark-master spark-submit \
  --master spark://spark-master:7077 /opt/workspace/spark_jobs/bronze/<ingest_job>.py --batch-date $d; done
```

## Goal
Turn your Bronze table(s) into cleansed, conformed Silver Delta tables for one `batch_date` at a time.
Route every invalid row to quarantine with its reasons, and write DQ results to the audit table.
**Reference implementation: `spark_jobs/silver/transform_timesheets.py`** (Simon, on `main` after Step 0).
Copy its structure: `deduplicate` → `evaluate` (build `dq_reasons`) → split valid/quarantine → `write_daily` → checks.

## Layout and helpers
```python
from spark_jobs.common.bronze_io import write_daily
from spark_jobs.common.spark_session import get_lakehouse_root, get_spark_session, join_path
from spark_jobs.silver.hr_dq import make_result, ratio_result   # DQCheckResult builders
from dq.framework import write_audit_results                      # see transform_timesheets.py

bronze_path     = join_path(lakehouse, "bronze", "<table>")
silver_path     = join_path(lakehouse, "silver", "silver_<table>")
quarantine_path = join_path(lakehouse, "silver_quarantine", "<table>")
audit_path      = join_path(lakehouse, "dq", "dq_audit_results")
```
- Read Bronze filtered to `_batch_date = batch_date`. If it has no rows, return `None` and write nothing.
- Quarantine rows keep all columns + `dq_reasons: array<string>` + `_batch_date`. Build reasons with
  `F.array_compact(F.array(F.when(cond, F.lit("reason")), ...))` and split on `F.size("dq_reasons") > 0`.
- Deduplicate with `row_number()` over a deterministic order (e.g. `_ingested_at` desc, then all
  value columns). Write your tie-breaker rule in the module docstring; the spec requires this.
- `write_daily` = idempotent `replaceWhere` on `_batch_date`; a re-run must give identical counts.

## Job contract (keep the skeleton signatures)
`run(spark, batch_date, lakehouse_root=None, run_id=None)` plus the existing argparse `main`
(`--batch-date`, `--lakehouse-root`, `--run-id`). Don't change them: Barbora's DAG calls them.

## Assignments and expected results (days 2026-01-01..14)
| Owner | File | Must hit |
|---|---|---|
| Simon | `silver/transform_employees_scd2.py`, `silver/transform_timesheets.py` (done, merge) + new `silver/transform_reference.py` → `silver_projects` | timesheets ~29,771 valid; SCD2 no overlaps; projects 800 |
| Eliška | `silver/transform_fx_rates.py` (**own PR, first**), then `silver/transform_invoices_expenses.py` | fx 84 rows, 0 NULL; invoices 43 orphans quarantined, 232 credit notes, 211 EU dates parsed; expenses 6,552 |
| Anna | `silver/transform_crm_events.py` | 42,507 events; VIP_CORP_001 19,151 (45.05 %); Spark UI evidence |
| Person 6 | `silver/transform_surveys.py` | 746 responses; 18 bad scores quarantined; 40 blank comments flagged |
| Barbora | `dags/medallion_daily_dag.py`, `dq/checks.py` | Silver tasks + `dq_silver_gate` wired; CI green |
| Krystof | Step 0 merges, Bronze/Silver backfill ×2, count verification | all counts above, identical on re-run |

## Per-job instructions and gotchas

**fx_rates (Eliška).** One row per (date, pair) with no gaps. Build the spine from the first Bronze
date up to `batch_date` (`F.sequence` + explode, cross-joined with the 6 pairs), left-join Bronze, and
forward-fill with `F.last("rate", ignorenulls=True)` over `Window.partitionBy(pair).orderBy(date)
.rowsBetween(Window.unboundedPreceding, 0)`. You must **read past days** so that Saturday/Sunday
take Friday's rate. Write only the `batch_date` partition. Weekend batch dates have no Bronze file,
but they still need output rows. 2026-01-01 is a Thursday, so there is no leading gap.

**invoices (Eliška).** `issued_date = coalesce(to_date(issued_at, "yyyy-MM-dd"), to_date(issued_at, "dd.MM.yyyy"))`,
and the same for `paid_date` (NULL `paid_at` = unpaid, which is valid, not an error). Orphans: `left_anti` join
against `silver_projects` → quarantine reason `orphan_project_id`. Negative `amount` is a valid credit
note: `is_credit_note = amount < 0`. `amount_eur` = join `silver_fx_rates_daily` on `issued_date` and
currency (EUR = 1.0), and `net_amount_eur` follows from that. Check that no valid row has NULL `amount_eur`
(`dq/checks.py::check_zero_null_eur`).

**expenses (Eliška).** Dedup by `exp_id` (6,894 → 6,552), then FX to `amount_eur` like invoices.
Keep the 7 categories as they are.

**crm_events (Anna).** Parse `timestamp` to UTC `TIMESTAMP` (`to_utc_timestamp` / explicit format).
Parse `payload` with `from_json` per `event_type` (or `get_json_object` for the key fields: latency,
ticket severity, ARR delta, which Gold needs) and keep `payload_raw`. Join `silver_clients` for
`client_tier`. Clients has only 300 rows, so **broadcast** is the simple fix. For evidence, run once with
`spark.sql.autoBroadcastJoinThreshold=-1` and AQE skew off (skewed sort-merge join, one long task) and
once optimized, and screenshot the stage task-duration view from the Spark UI for each run, into `docs/evidence/`.

**surveys (Person 6).** Dedup responses by `survey_id` (760 → 746). `explode` the `answers` array
(`question_id, dimension, numeric_score, written_answer`) and join `bronze/survey_questions` on
`question_id` for `scale_min`/`scale_max`. Quarantine answers outside the scale (the -1 and 11 scores,
18 rows). `has_written_comment = trim(written_answer) != ''` (handle NULL → false). `enps_category` from the
eNPS question score: 9–10 Promoter, 7–8 Passive, 0–6 Detractor.

**Barbora (DAG + gate).** Replace the Silver placeholders with `BashOperator` spark-submits, using the
dependencies employees→timesheets, fx_rates→invoices_expenses, clients→crm_events, (projects→invoices).
`dq_silver_gate` = SCD2 no-overlap, zero NULL EUR, quarantine ratio (WARN), all via `dq/checks.py`.

## Test and verify (Docker; native Windows has winutils issues)
```bash
docker compose run --rm spark-master pytest tests/test_silver_<domain>.py -v   # copy tests/test_silver_hr.py style
uvx --system-certs ruff check . && uvx --system-certs ruff format --check .       # CI enforces, line length 100
for d in 2026-01-{01..14}; do docker compose exec spark-master spark-submit \
  --master spark://spark-master:7077 /opt/workspace/spark_jobs/silver/<job>.py --batch-date $d --run-id manual_$d; done
```
Compare against `docs/SANITY_CHECKS.md` §1.B, run the loop again, counts must be identical.
Post your final counts in the team chat for Krystof's verification sheet.

## Column contract (Gold depends on it; don't rename)
Keep the Bronze source column names. Derived names follow the spec exactly: `valid_from`, `valid_to`,
`is_current`, `issued_date`, `paid_date`, `amount_eur`, `is_credit_note`, `net_amount_eur`,
`client_tier`, `has_written_comment`, `enps_category`, `dq_reasons`. Ask Krystof before deviating.

## Git
Branch `feat/silver-<domain>`, small PR to `main`, one reviewer. Don't commit `.env`, `data/` or
`lakehouse/`. Commit messages end with the attribution line your Claude Code session specifies.
