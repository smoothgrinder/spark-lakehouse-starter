# Gold Handoff (for your Claude Code)

Read `CLAUDE.md`, `docs/GOLD_PLAN.md`, `docs/STUDENT_ASSIGNMENT.md` §4.2.C and §4.5, and
`docs/SANITY_CHECKS.md` §2 first. Work only in your own file(s); don't touch teammates' deliverables.
The definitions below are already agreed: implement them as written and put them in your module docstring.

## Before you start
`feat/gold-project-profitability` has to be on `main` (Barbora merges it, see `GOLD_PLAN.md` Step 0).
While you wait, rebuild Silver (below) and read your section. Then:
```bash
git checkout main && git pull
git checkout -b feat/gold-<mart>
# Rebuild Bronze + Silver for days 1-14 (Docker), in this order:
for d in 2026-01-{01..14}; do
  for j in bronze/ingest_clients bronze/ingest_reference bronze/ingest_hr bronze/ingest_finance \
           bronze/ingest_crm_surveys; do
    docker compose exec spark-master spark-submit --master spark://spark-master:7077 \
      /opt/workspace/spark_jobs/$j.py --batch-date $d
  done
  for j in transform_clients transform_reference transform_employees_scd2 transform_fx_rates \
           transform_timesheets transform_invoices_expenses transform_crm_events transform_surveys; do
    docker compose exec spark-master spark-submit --master spark://spark-master:7077 \
      /opt/workspace/spark_jobs/silver/$j.py --batch-date $d --run-id manual_$d
  done
done
```
If you already have Silver for days 1–14 from the Silver sprint, skip this.

## Goal
Build one Gold mart from Silver, **as of `batch_date`**: read Silver, keep only rows dated `<= batch_date`,
aggregate to the mart's grain, and **overwrite** the whole Gold table. Re-running a date gives the same table.
**Reference implementation: `spark_jobs/gold/build_project_profitability.py`** (Krystof, on `main` after Step 0).
Copy its structure: pure `build(...)` function on DataFrames (easy to test) → `run()` reads Silver, calls
`build`, adds `_as_of_date`, `_run_id`, `_gold_updated_at`, writes with `mode("overwrite")` +
`overwriteSchema`.

## Layout and helpers
```python
from spark_jobs.common.spark_session import get_lakehouse_root, get_spark_session, join_path

silver = spark.read.format("delta").load(join_path(lakehouse, "silver", "silver_<table>"))
gold_path = join_path(lakehouse, "gold", "gold_<mart>")
```
- Point-in-time join to `silver_employees_scd2` (half-open intervals):
  `emp_id = emp_id AND d >= valid_from AND d < valid_to`. Never use `is_current` for history.
- Months: `F.date_format(col, "yyyy-MM")`. Safe percentage: `F.when(den != 0, F.round(num / den * 100, 2))`.
- Money rounded to 2 decimals, percentages 0–100. Output columns exactly as in `GOLD_PLAN.md`.

## Job contract (keep the skeleton signatures)
`run(spark, batch_date, lakehouse_root=None, run_id=None)` plus the existing argparse `main`
(`--batch-date`, `--lakehouse-root`, `--run-id`). Don't change them: Barbora's DAG calls them.

## Per-mart definitions

**gold_department_finance (Eliška).** Grain `(department, category, year_month)`.
- From `silver_expenses` (`expense_date <= batch_date`): `total_expense_eur = round(sum(amount_eur), 2)`,
  `expense_count = count(*)`.
- Department-month figures, joined onto every category row of that department and month:
  - `headcount`: distinct `emp_id` whose SCD2 version valid on the **reference day** has `is_active = true`
    and that `department`. Reference day = last day of the month, or `batch_date` if earlier.
  - `billable_hours`: sum of `silver_timesheets.hours` in the month (`work_date <= batch_date`), with the
    department taken from the SCD2 version valid on `work_date`.
  - `available_hours = headcount × 8 × weekdays` from the 1st of the month to the reference day.
  - `billable_utilization_pct = billable_hours / available_hours × 100` (NULL if 0).
- Check: Σ `expense_count` = **6,552** and Σ `total_expense_eur` = Σ `silver_expenses.amount_eur` (days 1–14).

**gold_client_engagement (Anna).** Grain `(client_id, client_tier, event_type, event_date)`, from
`silver_crm_events` with `event_date <= batch_date`.
- `event_count = count(*)`, `avg_api_latency_ms = round(avg(api_latency_ms), 2)` (only `api_call` rows
  have it; NULL otherwise), `critical_ticket_count = sum(is_critical_ticket as int)`,
  `pipeline_arr_delta_eur = round(coalesce(sum(arr_delta_eur), 0), 2)`.
- No join needed: Silver already has `client_tier`. The `groupBy` handles the VIP skew fine.
- Check: Σ `event_count` = **42,507**, `VIP_CORP_001` = **19,151** (45.05 %).

**gold_hr_enps_analytics (David).** Grain `(department, seniority_level, work_mode, survey_wave)`.
- `survey_wave`: take the distinct `to_date(submitted_ts)` of `silver_survey_responses` (`<= batch_date`),
  sort them, start a new wave when the gap to the previous survey day is **more than 7 days**, number
  waves 1, 2, 3… (cumulative sum over a window). Wave 1 = days 9–16. Don't hard-code dates.
  `wave_start` = first survey day of the wave; `next_wave_start` = first day of the next wave
  (or `batch_date + 1` for the last wave).
- Respondent attributes: the SCD2 version valid on the response's submission date.
- `respondent_count`: responses with `enps_score` between 0 and 10 (the 4 with −1 are excluded).
  `promoter_count` (9–10), `passive_count` (7–8), `detractor_count` (0–6),
  `enps_score = round((promoters − detractors) / respondent_count × 100, 2)`.
- `avg_q02` … `avg_q10`: from `silver_survey_answers` joined on `survey_id`, average `numeric_score` per
  question (pivot on `question_id` with the explicit list `Q02`…`Q10`), rounded to 2.
- Attrition per group and wave: `headcount` = employees active on `wave_start` (SCD2 version valid that day,
  grouped by that version's department/seniority/work mode). `voluntary_leavers` / `involuntary_leavers` =
  those of them whose `termination_date` is in `[wave_start, next_wave_start)`, by `churn_type`.
  Rates = leavers / headcount × 100.
- Full outer join of the survey part and the attrition part on the 4 grain columns (fill counts with 0).
- Check: Σ `respondent_count` = **742**; company eNPS from the summed counts = **−66.04**.

**gold_employee_churn_features (Simon).** Grain `emp_id`. `SNAPSHOT_DATE = 2026-01-17` (module constant,
also `--snapshot-date` option). If `batch_date < SNAPSHOT_DATE`, write nothing and return `None`.
- Population: employees whose SCD2 version valid on the snapshot date has `is_active = true`. All
  attribute features come **from that version** (not `is_current`, which leaks the termination).
- `compa_ratio = hourly_rate_eur / median(hourly_rate_eur)` over `(department, seniority_level)` within the
  population (`F.median`), rounded to 4.
- `tenure_years = datediff(snapshot, hire_date) / 365.25` (2 dp);
  `months_since_promotion = months_between(snapshot, coalesce(last_promotion_date, hire_date))` (1 dp).
- From `silver_timesheets` with `work_date <= snapshot`: `avg_daily_hours` = sum(hours) / distinct work
  days (NULL if none), `weekend_work_days` = distinct Saturday/Sunday work days (0 if none).
- Survey: the employee's response submitted `<= snapshot` (Wave 1; latest if several).
  `has_survey_response`, `enps_score` (NULL if outside 0–10), `q02` … `q10` = that response's scores.
- Label: `churned_within_quarter = 1` if the employee's `termination_date` (from any SCD2 version, as of
  `batch_date`) is in `(snapshot, snapshot + 90 days]`, else 0.
  `label_complete = batch_date >= snapshot + 90 days` (2026-04-17).
- Test must include a leakage case: an employee who changes department after the snapshot keeps the old one.

**ML bonus (Simon, after the mart).** Train on the 200-day table (`label_complete = true`), stratified split,
scikit-learn logistic regression or random forest. Report ROC-AUC and the top 10 feature importances,
save them to `lakehouse/gold/churn_model_metrics` (Delta) and show them in `reporting/views/churn.py`.
Never use `churned_within_quarter`, `label_complete`, `snapshot_date` or `emp_id` as features.

**Barbora (DAG, gate, DQ tab).**
- In `gold_marts`, replace the 5 `EmptyOperator`s with `BashOperator`s using
  `_spark_submit_cmd("/opt/workspace/spark_jobs/gold/<job>.py", include_run_id=True)`, all in parallel.
- `dq/gold_gate.py` (copy `dq/silver_gate.py`, `layer="gold"`): table exists (churn only from the snapshot
  date on), `check_expected_schema` with the contract columns, `check_unique_key` on each grain. ERROR:
  `enps_score` in [−100, 100], attrition rates in [0, 100], `compa_ratio > 0`, `churned_within_quarter`
  in {0, 1}, Σ `event_count` = `silver_crm_events` rows, Σ `expense_count` = `silver_expenses` rows.
  WARN: `billable_utilization_pct > 100`, `gross_margin_pct < −100`.
- `refresh_reporting_layer`: a `BashOperator` that checks each Gold table has a `_delta_log` folder.

## Dashboard tabs
Krystof's `reporting/app.py` imports `render()` from each `reporting/views/<tab>.py` and shows it in
`st.tabs`. Each owner writes only their own view file:
```python
from reporting.db import read_delta_table


def render() -> None:
    df = read_delta_table("gold/gold_<mart>")
    if df is None:
        st.info("gold_<mart> is not built yet.")
        return
    ...  # filters (st.selectbox / st.multiselect), st.metric, st.bar_chart / st.line_chart, st.dataframe
```
Read **only** Gold tables and `dq/dq_audit_results` (graded). Cover the items listed for your view in
`STUDENT_ASSIGNMENT.md` §4.5. Krystof: finance.py · David: hr.py · Anna: crm.py · Barbora: dq.py ·
Simon: churn.py. Dashboard: `docker compose up -d reporting`, then http://localhost:8501
(`docker compose restart reporting` if a change doesn't show).

## Test and verify (Docker)
```bash
docker compose run --rm spark-master pytest tests/test_gold_<mart>.py -v   # copy test_gold_project_profitability.py
uvx --system-certs ruff check . && uvx --system-certs ruff format --check .   # CI enforces, line length 100
docker compose exec spark-master spark-submit --master spark://spark-master:7077 \
  /opt/workspace/spark_jobs/gold/<job>.py --batch-date 2026-01-14 --run-id manual_gold
```
Run it twice and compare the row count and your check number. Post both in the team chat for Eliška's
verification sheet.

## Git
Branch `feat/gold-<mart>`, small PR to `main`, one reviewer. Don't commit `.env`, `data/` or `lakehouse/`.
Commit messages end with the attribution line your Claude Code session specifies.
