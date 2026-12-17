# Gold Tier Plan (one-afternoon sprint, 6 people)

Spec: `docs/STUDENT_ASSIGNMENT.md` §4.2.C (marts), §4.5 (reporting), §6 (rubric). KPI formulas:
`docs/SANITY_CHECKS.md` §2. Silver counts we build on: `docs/VERIFICATION.md`.
Per-person instructions for your Claude Code: `docs/GOLD_HANDOFF.md`.

## Where we are
Bronze and Silver are merged on `main` and verified for days 1–14 (twice, identical counts).
Gold, the dashboard, the Gold DAG tasks and most of `docs/architecture.md` are still TODO.
SANITY_CHECKS has **no Gold counts**, so we verify Gold by reconciling it with Silver (numbers below).

## How we keep it to one afternoon
1. **Everyone starts at the same time** (ideally on a call), right after Step 0.
2. **The judgement calls are already made** in `GOLD_HANDOFF.md` (survey waves, attrition, utilization,
   churn cut-off). Implement them as written; if you disagree, say so in the chat, don't redesign.
3. **Nobody waits for anybody.** Each mart reads Silver that already exists. Each dashboard tab is built
   against the column contract below with a few fake rows, then pointed at the real table.
4. **Small PRs, one reviewer, merged within the hour.** Each person edits only their own files.

## Step 0, the blocker: merge the open branches (Barbora, ~20 min)
`feat/gold-project-profitability` is the **reference Gold job** that everyone copies, but it is not on
`main`. `docs/finance-silver-verification` and `docs/silver-dq-audit` are open too. Barbora (repo owner)
opens the PRs if they don't exist and merges in this order: `feat/gold-project-profitability` (Simon
reviews) → `docs/finance-silver-verification` → `docs/silver-dq-audit`. Post in the chat when it's done.
The dashboard frame is **not** a blocker: each tab is its own file with a `render()` function, so you can
write and commit it before `app.py` imports it.

## Definition of done
- Every mart is in `lakehouse/gold/<table>` as Delta, rebuilt from Silver **as of `batch_date`** (only
  rows with a date `<= batch_date`) and fully overwritten, like `build_project_profitability.py`. Re-running
  a date gives the identical table; running the 70-day holdout in date order just extends it.
- One row per grain key, grain columns never NULL, and the mart ends with `_as_of_date`, `_run_id`,
  `_gold_updated_at`.
- Totals reconcile with Silver (numbers in the table below), and a second run for 2026-01-14 is identical.
- One test file per mart (`tests/test_gold_<mart>.py`, small hand-made DataFrames like
  `tests/test_gold_project_profitability.py`), `ruff check` + `ruff format` clean, PR merged.
- Each dashboard tab reads **only** Gold and `dq_audit_results` (graded), and loads without errors when
  its table is missing (shows "not built yet").
- KPI definitions and judgement calls are in the module docstring (they go into `architecture.md`).

## Who does what (owners to confirm in the team chat)
Each mart goes to the person who built the Silver tables it reads, and each dashboard tab to the person
who owns its data. To avoid merge conflicts, every tab is its own file in `reporting/views/`.

| Who | Deliverables | Done when (days 1–14) | Time |
|---|---|---|---|
| **Krystof** (`sazk06`) | `gold_project_profitability` (done; Barbora merges it in Step 0). **Storage & partitioning** section of `architecture.md` §2 (Silver and Gold rows: paths, partitions, `replaceWhere` vs. as-of overwrite). **Dashboard frame**: `reporting/app.py` with the Overview, the 4 required views and a Churn model tab, shared filters, imports `reporting/views/*.py`. **Finance & Profitability tab** (`views/finance.py`, both finance marts), including the **overall project summary** the spec asks for next to the monthly grain. Architecture diagram (`architecture.md` §1) and §7 | app runs with all tabs; Finance tab shows margins, credit notes, budget burn, department expenses | ~3 h |
| **Eliška** (`nike03156`) | `gold/build_department_finance.py`. **Gold verification sheet** in `VERIFICATION.md` (run all 5 marts twice, record the reconciliation numbers below) | Σ `total_expense_eur` = Σ `silver_expenses.amount_eur`; Σ `expense_count` = **6,552**; sheet filled | ~3.5 h |
| **Anna** (`stupydo`) | `gold/build_client_engagement.py` + **CRM tab** (`views/crm.py`). Still open from Silver: **Spark UI skew evidence** (`architecture.md` §5) | Σ `event_count` = **42,507**; `VIP_CORP_001` = **19,151** (45.05 %) | ~3.5 h |
| **David** (`david-hora`) | `gold/build_hr_enps_analytics.py` + **HR & eNPS tab** (`views/hr.py`). The whole tie-breaker table in `architecture.md` §4 (copy each rule from the module docstrings) | Σ `respondent_count` = **742**; company eNPS = (53 − 543) / 742 × 100 = **−66.04** | ~3.5 h |
| **Simon** (`simonbartek`) | `gold/build_employee_churn_features.py`, then the **ML bonus** (+10 pts): churn model on that table, ROC-AUC + top feature importances, shown in his own `views/churn.py` (Krystof's frame adds it as a sixth tab). Still open from Silver: `architecture.md` §3 (SCD2) | one row per employee active on 2026-01-17; no feature uses data after the cut-off; model reported with no leakage | ~3 h + ~2 h bonus |
| **Barbora** (`synackovabab-bit`) | **Step 0 merges** (first, ~20 min). Then DAG: the 5 Gold spark-submit tasks, `dq/gold_gate.py` as `dq_gold_gate`, `refresh_reporting_layer`. **Data Quality tab** (`views/dq.py`). Then the **200-day backfill** + idempotency re-run and `runbook.md` | DAG parses; gate fails on an ERROR check; end-to-end run for 2026-01-14 succeeds | ~3.75 h + backfill run time |

Everyone: add your own checks to the DQ table in `architecture.md` §6.

## Column contract (the dashboard depends on it; don't rename)
Grain columns first, then metrics, then `_as_of_date`, `_run_id`, `_gold_updated_at`.
- `gold_project_profitability` (done): `project_id, year_month, client_id, budget_eur, invoiced_revenue_eur,
  credit_notes_eur, net_revenue_eur, billable_hours, labor_cost_eur, gross_margin_eur, gross_margin_pct,
  labor_cost_to_date_eur, budget_utilization_pct, unrated_hours`
- `gold_department_finance`: `department, category, year_month, total_expense_eur, expense_count, headcount,
  billable_hours, available_hours, billable_utilization_pct`
- `gold_client_engagement`: `client_id, client_tier, event_type, event_date, event_count, avg_api_latency_ms,
  critical_ticket_count, pipeline_arr_delta_eur`
- `gold_hr_enps_analytics`: `department, seniority_level, work_mode, survey_wave, respondent_count,
  promoter_count, passive_count, detractor_count, enps_score, avg_q02` … `avg_q10, headcount,
  voluntary_leavers, involuntary_leavers, voluntary_attrition_rate, involuntary_attrition_rate`
- `gold_employee_churn_features`: `emp_id, snapshot_date, department, seniority_level, work_mode, distance_km,
  manager_id, hourly_rate_eur, compa_ratio, tenure_years, months_since_promotion, avg_daily_hours,
  weekend_work_days, has_survey_response, enps_score, q02` … `q10, churned_within_quarter, label_complete`

`year_month` is a `yyyy-MM` string, dates are DATE, money is EUR rounded to cents, percentages are 0–100.
If you need to deviate, post it in the team chat before merging.

## Timeline (~4 h, everyone in parallel)
1. **0:00–0:20** Barbora merges Step 0. Everyone else rebuilds Silver for days 1–14 locally (command in
   `GOLD_HANDOFF.md`) and reads their section of the handoff. Krystof starts the dashboard frame and §2.
2. **0:20–2:30** Branch `feat/gold-<mart>` from the fresh `main`. Build the mart, run it for 2026-01-14 in
   Docker, check the reconciliation number, write the test. Barbora wires the DAG and the gate.
3. **2:30–3:15** Build your dashboard tab against the real table. Ruff, PR to `main`, one reviewer.
4. **3:15–4:00** Merge. Eliška runs all five marts twice and fills the verification sheet. Barbora runs the
   DAG end to end for 2026-01-14 and starts the 200-day backfill. Screenshots of every tab for the demo.

## Run (in Docker)
```bash
docker compose exec spark-master spark-submit --master spark://spark-master:7077 \
  /opt/workspace/spark_jobs/gold/build_department_finance.py --batch-date 2026-01-14 --run-id manual_gold
docker compose up -d reporting   # dashboard at http://localhost:8501
```
Each mart is rebuilt as of the date, so one run for the last day is enough for a check;
the DAG still runs it every day.

## Risks
- **Churn leakage:** take the SCD2 version **valid on the cut-off date**, never `is_current` (the current
  version already contains the termination). Only timesheets and surveys up to the cut-off are features.
  The label is only complete once `batch_date` is 90 days past the cut-off (`label_complete`).
- **`survey_wave` is not a Silver column.** Wave 1 is days 9–16. Derive waves from the data (see the
  handoff), not from hard-coded dates, so the holdout works.
- Department-level numbers (headcount, utilization) repeat on every category row of
  `gold_department_finance`. The Finance tab must not sum them across categories.
- `VIP_CORP_001` is 45 % of CRM events. A `groupBy` is fine (partial aggregation), but don't join the
  events to anything big without broadcast.
- Only Krystof edits `reporting/app.py`; everyone else edits only their own `reporting/views/<tab>.py`.
- Avast HTTPS scanning still breaks `uv`/Docker downloads on some laptops (see `SILVER_PLAN.md`).
