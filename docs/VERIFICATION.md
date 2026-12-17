# Verification Sheet (days 2026-01-01 – 01-14)

Owner: Krystof (`sazk06`). Each layer is run for all 14 days **twice** in one Spark session on the
Docker cluster; "idempotent" means pass 1 and pass 2 give identical counts. Expected values come from
`docs/SANITY_CHECKS.md` §1 unless noted.

## Bronze (verified 2026-12-03, `main` @ `22eeae7`)

| Table | Expected | Pass 1 | Pass 2 | Partitions | Result |
|---|---:|---:|---:|---:|---|
| clients | 300 | 300 | 300 | 1 | ✅ |
| projects | 800 | 800 | 800 | 1 | ✅ |
| survey_questions | 10 | 10 | 10 | 1 | ✅ |
| employees | 16,800 | 16,800 | 16,800 | 14 | ✅ |
| timesheets | 34,675 | 36,368 | 36,368 | 14 | ✅ see note |
| fx_rates | 60 | 60 | 60 | 10 (no weekends) | ✅ |
| invoices | 4,445 | 4,445 | 4,445 | 14 | ✅ |
| expenses | 6,894 | 7,191 | 7,191 | 14 | ✅ see note |
| crm_events | 42,507 | 42,507 | 42,507 | 14 | ✅ |
| employee_surveys | 760 | 787 | 787 | 6 (days 9–14) | ✅ see note |

**Note: the dataset has more duplicates than SANITY_CHECKS states.** For timesheets, expenses and
employee_surveys, the raw landing files (counted independently with DuckDB) hold exactly the Bronze
totals above, so Bronze is lossless. The distinct key counts match the doc exactly, so the Silver
targets are unchanged; only the number of removed duplicates differs:

| Table | Raw rows | Distinct key | Duplicates to remove (doc says) |
|---|---:|---:|---:|
| timesheets (`ts_id`) | 36,368 | 33,051 | 3,317 (1,624) |
| expenses (`exp_id`) | 7,191 | 6,552 | 639 (342) |
| employee_surveys (`survey_id`) | 787 | 746 | 41 (14) |

## Silver

| Table | Owner | Target | Pass 1 | Pass 2 | Result |
|---|---|---|---:|---:|---|
| silver_employees_scd2 | Simon | no overlaps, one current version per employee | 1,204 rows / 1,200 emp / 1,200 current | identical | ✅ ² |
| silver_timesheets | Simon | 26,709 valid | 26,709 valid + 6,342 quarantined | identical | ✅ ² |

| silver_projects | Simon | 800 | 800 (0 quarantined) | identical | ✅ ⁴ |
| silver_fx_rates_daily | Eliška | 84 rows, 0 NULL rates | 84 rows, 0 NULL | identical | ✅ ⁴ ⁶|
| silver_invoices | Eliška | 4,402 valid + 43 quarantined; 450 credit notes; 441 EU `issued_at` + 270 EU `paid_at` parsed; 1,335 unpaid ¹ | 4,402 + 43; 450; 441 + 270; 1,335; 0 NULL `amount_eur` | identical | ✅ ⁴ ⁶|
| silver_expenses | Eliška | 6,552 | 6,552 (unique `exp_id`, 0 quarantined, 0 NULL `amount_eur`) | identical | ✅ ⁴ ⁶ |
| silver_crm_events | Anna | 42,507; VIP_CORP_001 19,151 (45.05 %) | 42,507 (0 quarantined); VIP 19,151 (45.05 %); 0 NULL `client_tier` | identical | ✅ ⁵ |
| silver_survey_responses | David | 746 (41 exact dupes removed); 53 Promoter / 146 Passive / 543 Detractor / 4 NULL (score −1) ³ | 746; 53 / 146 / 543 / 4 | identical | ✅ ⁴ |
| silver_survey_answers | David | 7,422 valid + 38 out-of-range quarantined (= 746 × 10); 61 blank comments flagged ³ | 7,422 + 38; 61 | identical | ✅ ⁴ |

¹ **Corrected from SANITY_CHECKS** (it says 211 EU dates / 232 credit notes / 1,352 unpaid), recounted
from the landing JSONL for days 1–14 and matching Eliška's own count. Across all 4,445 raw rows:
441 EU `issued_at`, 274 EU `paid_at`, 455 credit notes, 1,352 unpaid. After removing the 43
`PRJ_ORPHAN_*` rows, `silver_invoices` should hold 450 credit notes, 1,335 unpaid and 270 EU
`paid_at`. The 1,352 in the doc includes orphans.

² **Silver HR verified 2026-12-03** (`main` @ `22eeae7`), both jobs run per day in date order, 14 days ×
2 passes, no DQ gate failures. SCD2: 4 attribute changes in 14 days, exactly one current version per
employee. Timesheets reconcile: 26,709 valid + 6,342 quarantined = 33,051 distinct `ts_id` (no
duplicate `ts_id` among valid rows). Quarantine reasons (a row can have several): `missing_project_id`
3,331, `hours_over_24` 1,738, `hours_non_positive` 1,619; no `work_after_termination` or unknown-employee
rows in days 1–14. SANITY_CHECKS' ~29,771 is lower-quality guidance: the downloaded data has more
anomalies than the doc lists (1,742 / 908 / 876), just as it has more duplicates.


³ **Corrected from SANITY_CHECKS/SILVER_PLAN** (they say 14 dupes / 18 out-of-range / 40 blank), recounted
from the landing JSONL for days 1–14 and matching David's count. 787 raw → 746 distinct `survey_id`
(41 exact copies, none spanning two days). Of 7,460 answers, 38 are outside the question's scale
(18 × −1, 20 × 11; the doc's 18 matches only the −1s). 62 written answers are blank: 61 on valid
answers (`has_written_comment = false`), 1 on a quarantined one. 4 responses have `enps_score = −1`
and are kept with `enps_category = NULL`.

⁴ **Final Silver run 2026-12-03** (`main` @ `7d9875b`): all merged Silver jobs (clients, projects,
employees SCD2, timesheets, fx_rates, invoices + expenses, surveys) run together in one Spark session
for days 1–14 in date order; "Pass 2" is an idempotency re-run of the last day (2026-01-14), which
gave identical counts for every table. No job errors and no DQ gate failures. The SCD2 and timesheets
numbers from footnote ² were reproduced exactly.

⁵ **CRM verified 2026-12-03** (`main` @ `ba2c247`): `transform_crm_events` run for days 1–14, then an
idempotency re-run of 2026-01-14, identical counts, no job errors or DQ gate failures. Every event
matched a client tier: Enterprise 21,534 / Standard 9,756 / Silver 7,696 / Gold 3,521.
**All 9 Silver tables are verified.**

⁶ **Silver Finance verified 2026-12-04** (`main` @ `7d9875b`). Bronze loaded once for days 1–14, then
`silver_clients` → `silver_projects` → `silver_fx_rates_daily` → `silver_invoices`/`silver_expenses`
run per day in date order, 14 days × 2 passes; all counts identical between passes. All Finance
`ERROR` checks passed (no DQ gate failures). FX: every calendar day present, weekends filled by LOCF.
Invoices: all 43 quarantined rows have the single reason `orphan_project_id`; 0 NULL `amount_eur`,
no duplicate `inv_id`. Expenses: 7,191 raw rows → 6,552 distinct `exp_id`, 0 quarantined, 0 NULL
`amount_eur`. Expected `WARN`s only: `quarantine_orphan_project_id` on all 14 days (1–7 orphans/day)
and `duplicate_rate` on 2026-01-06 (70 duplicate expense rows, above the 10 % threshold).
