# Silver Tier Plan (one-day sprint, 6 people)

Spec: `docs/STUDENT_ASSIGNMENT.md` §4.2.B. Expected counts: `docs/SANITY_CHECKS.md` §1.B.

## Step 0, the blocker: Bronze is not on `main`
Only `feat/bronze-dq-dag` is merged. `feat/bronze-io`, `feat/bronze-hr`, `feat/bronze-finance`,
`feat/bronze-crm-surveys` and `feat/silver-hr` are still open, so `ingest_*.py` on `main` are TODO
stubs and no Silver job can read real Bronze tables. **Merge first, in this order:**
`bronze-io` → `bronze-hr` → `bronze-finance` → `bronze-crm-surveys` → `silver-hr`.
Authors stay available to fix conflicts in their own files. Nobody branches for Silver until this is done.

## Definition of done
- Every Silver table is in `lakehouse/silver/silver_<table>` as Delta, partitioned by `_batch_date`,
  and written with `bronze_io.write_daily` (idempotent `replaceWhere`).
- Invalid rows go to `lakehouse/silver_quarantine/<table>` with `dq_reasons: array<string>` and
  `_batch_date`. Nothing is silently dropped, and valid + quarantined = deduplicated input.
- Each job writes its checks to `lakehouse/dq/dq_audit_results` (reuse `spark_jobs/silver/hr_dq.py`
  or `dq/checks.py`; don't write new helpers).
- Days 2026-01-01 – 01-14 match SANITY_CHECKS §1.B, and a second run gives identical counts.
- One test per job (`tests/test_silver_<domain>.py`), `ruff check` + `ruff format` clean, PR merged.

## Who does what

| Who | Job file(s) | Done when (days 1–14) |
|---|---|---|
| **Krystof** (`sazk06`) | Merge driver for Step 0, then the 14-day Bronze backfill + idempotency proof. Afterwards: the Silver count verification sheet, and agreeing the column contract with each owner (needed for Gold) | Bronze counts match §1.A twice; all Silver rows below are verified |
| **Simon** (`simonbartek`) | Merge `feat/silver-hr` (employees SCD2 + timesheets). Then a small `transform_reference.py` for `silver_projects` (needed by Eliška's orphan check), then review PRs | timesheets **26,709** valid (stricter than SANITY_CHECKS ~29,771: also quarantines work after termination + unknown employees); SCD2 has no overlapping `valid_from`/`valid_to` |
| **Eliška** (`nike03156`) | `transform_fx_rates.py` **first, in its own PR** (invoices/expenses depend on it), then `transform_invoices_expenses.py` | fx **84** rows, 0 NULL rates; invoices: 211 EU dates parsed, **43** orphans quarantined, **232** credit notes kept, 1,352 unpaid; expenses **6,552** distinct `exp_id` |
| **Anna** (`stupydo`) | `transform_crm_events.py`: UTC timestamp, `payload` parsing, skew-handled join to `silver_clients` (broadcast / AQE / salting) + **Spark UI screenshots** before and after | **42,507** events; `VIP_CORP_001` = 19,151 (45.05 %); screenshots in `docs/evidence/` |
| **David** (`david-hora`) | `transform_surveys.py`: `silver_survey_responses` + `silver_survey_answers`. Moved here from Anna so she can focus on the skew evidence (*Anna to confirm*) | **746** responses (14 dupes removed); **18** out-of-range scores quarantined; **40** blank comments flagged with `has_written_comment = false`; `enps_category` derived |
| **Barbora** (`synackovabab-bit`) | DAG: replace the Silver `EmptyOperator`s with `spark-submit` tasks (employees→timesheets, fx_rates→invoices/expenses, clients→crm_events); `dq_silver_gate` using `dq/checks.py`; keep CI green | DAG parses; `dq_silver_gate` fails on an ERROR check; end-to-end run for 2026-01-05 succeeds |

## Column contract for Gold (Krystof needs these names; don't rename them)
Keep the Bronze source column names, and add these derived columns exactly as the spec names them:
- `silver_employees_scd2`: `valid_from`, `valid_to`, `is_current`, `hourly_rate_eur`, `department`, `termination_date`, `churn_type`
- `silver_invoices`: `issued_date`, `paid_date` (DATE), `amount_eur`, `is_credit_note`, `net_amount_eur`
- `silver_expenses`, `silver_fx_rates_daily`: `amount_eur`; one rate per (pair, day), with no gaps
- `silver_survey_answers`: one row per (`survey_id`, question), `has_written_comment`; responses: `enps_category`
- `silver_crm_events`: UTC `TIMESTAMP`, `client_tier` from the clients join

If you need to deviate, post it in the team chat before merging.

## Timeline (~5 h)
1. **0:00–0:45** Krystof merges Step 0 with the authors. Everyone else reads §4.2.B, profiles their
   landing data and writes transform logic against small test DataFrames (this needs no Bronze).
2. **0:45–1:15** Branch `feat/silver-<domain>` from the fresh `main`. Eliška opens the fx_rates PR, Simon
   merges silver-hr + projects. Krystof runs the 14-day Bronze backfill twice.
3. **1:15–3:00** Implement, run 01-01..01-14 in Docker, and compare against §1.B.
4. **3:00–3:30** Tests, ruff, PRs. Two approvals are not needed; one reviewer (Simon/Krystof) is enough.
5. **3:30–4:30** Merge. Krystof runs all Silver jobs for 14 days twice (idempotency); Barbora runs the DAG.
6. **4:30–5:00** Evidence: counts table + Spark UI screenshots + DQ audit sample in `docs/`.

## Run (in Docker)
```bash
for d in 2026-01-{01..14}; do
  docker compose exec spark-master spark-submit --master spark://spark-master:7077 \
    /opt/workspace/spark_jobs/silver/transform_fx_rates.py --batch-date $d --run-id manual_$d
done
```

## Risks
- `transform_invoices_expenses.py` holds two tables; Eliška is the only one editing it.
- fx_rates for a weekend `batch_date` must forward-fill from Friday, so the spine has to look back
  past the current batch day; otherwise Monday-to-Friday works but weekend invoices get NULL `amount_eur`.
- CRM skew evidence needs the Spark UI (`:4040` / history server). Take the screenshots *during* the run.
- Avast HTTPS scanning breaks `uv`/`pip`/Docker downloads on some laptops (TLS `UnknownIssuer`):
  turn off HTTPS scanning in Avast, or point `SSL_CERT_FILE`/`AWS_CA_BUNDLE` at an export of the Windows root certificates.
- The flow is `feat/*` → `develop` → `main`, but there is no `develop` on the remote yet; PRs go to `main` today.
