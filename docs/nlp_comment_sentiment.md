# NLP bonus: sentiment and topics of employee survey comments

> Owner: Role D (Jan Vetešník). Job: `spark_jobs/gold/build_survey_comment_sentiment.py`.
> Mart: `gold/gold_survey_comment_sentiment`. Dashboard: View 2 "HR, Attrition & eNPS Pulse",
> section *Employee comment insights* (`reporting/views/comment_insights.py`).

## 1. Business question
The eNPS score says *how* employees feel; the free-text comments say *why*. HR wants to see,
per department, seniority, work mode and survey wave, which topics people write about and
whether the tone is positive or negative, without reading hundreds of comments by hand.

## 2. Data flow
```
bronze/employee_surveys ─► silver_survey_responses (overall_comment, eNPS-valid only)
                       └─► silver_survey_answers   (written_answer per question)
silver_employees_scd2 ─────────────────────────────┐ (point-in-time on submitted_date)
                                                    ▼
                         gold_survey_comment_sentiment (one row per comment)
```
- Only answers whose `survey_id` is in `silver_survey_responses` are used, so the comment
  population is exactly the eNPS respondents (answers of quarantined responses are excluded).
- Blank comments (normalised to NULL in Silver, WARN check `missing_written_comment`) are skipped.
- Department / seniority / work mode come from the SCD2 version valid on the submission date,
  so a later transfer or promotion does not rewrite history.

## 3. Method (transparent, reproducible, no external model)
1. **Tokenise:** lower case, keep letters and apostrophes, split on whitespace.
2. **Sentiment:** sum of word weights from a workplace lexicon (~130 words, -3 … +3).
   A word is negated (weight × -1) when one of the two previous tokens is a negation
   ("not good", "no support"). The sum is normalised to (-1, 1) like VADER:
   `score = s / sqrt(s² + 15)`. Label: `positive` ≥ 0.05, `negative` ≤ -0.05, else `neutral`.
3. **Topic:** the keyword group with the most hits (work_life_balance, compensation,
   manager_support, career_growth, tools_and_processes, team_collaboration, recognition,
   leadership_vision, work_mode, culture; ties alphabetical). Without a hit: the question's
   dimension for answers (e.g. `role_clarity`), `general` for overall comments. Keyword groups
   reuse the survey dimension names, so both sources form one consistent topic list.
4. **Keys:** `(survey_id, comment_source, question_id)` is unique; a deterministic `sha2` key
   is used internally, so re-runs produce identical rows.

Why a lexicon and not a pre-trained model: the cluster has no internet access at run time,
the result must be explainable to HR (every score can be traced to `positive_terms` /
`negative_terms` columns) and it runs in seconds on a 2-core worker.

## 4. Data quality (layer `gold`, written to `dq_audit_results`)
| Check | Severity |
| :--- | :--- |
| `not_null(survey_id)` | ERROR (blocks the run) |
| `unique(survey_id, comment_source, question_id)` | ERROR (blocks the run) |
| `sentiment_score` in [-1, 1] | ERROR (blocks the run) |
| `sentiment_label` in {positive, neutral, negative} | ERROR (blocks the run) |
| reconciliation: mart rows = non-blank comments of valid responses | ERROR (blocks the run) |
| `comment_without_department` (no SCD2 match on submission date) | WARN |

## 5. Results on real data (wave 1, batch 2026-01-14, run 3 Dec 2026)
| Step | Result |
| :--- | :--- |
| Silver surveys 2026-01-09 … 01-14 | 742 valid + 4 quarantined responses = 746 (matches SANITY_CHECKS) |
| Blank answer comments (WARN) | 13 + 14 + 8 + 8 + 11 + 7 = 61 |
| SCD2 as of 2026-01-14 | 1,200 employees, 1,204 versions |
| **Gold mart** | **8,068 comments: 3,288 positive (40.8 %), 2,961 neutral (36.7 %), 1,819 negative (22.5 %)** |

Screenshot: `docs/img/nlp_comment_insights.png`.

## 6. Tests
- `tests/test_gold_comment_sentiment.py` (PySpark, 5 tests): valid-responses-only population,
  negation and lexicon terms, keyword topics with dimension fallback, point-in-time SCD2 join,
  idempotent re-run (identical rows and gold audit). `docker compose run --rm spark-master pytest tests/test_gold_comment_sentiment.py -v` → 5 passed.
- `tests/test_reporting_comment_insights.py` (4 tests): missing mart, KPIs with unknown
  department, filters, net sentiment by group. `uv run pytest tests/test_reporting_comment_insights.py -v` → 4 passed.

## 7. How to run
```powershell
docker compose exec spark-master spark-submit --master spark://spark-master:7077 /opt/workspace/spark_jobs/gold/build_survey_comment_sentiment.py --batch-date 2026-01-14
docker compose restart reporting   # then http://localhost:8501 → HR tab
```
The job needs `silver_survey_responses`, `silver_survey_answers` and `silver_employees_scd2`.
In the DAG it is the task `gold_marts.build_survey_comment_sentiment` (after `dq_silver_gate`)
and `gold_survey_comment_sentiment` is in `GOLD_GATE_TABLES`, so `dq_gold_gate` is a real
`dq/gate.py --layer gold` task. Before the first survey wave (no Silver survey tables yet) the job
builds an empty mart with a PASS audit instead of failing
(`test_run_on_lakehouse_without_survey_tables_builds_empty_mart`).

Airflow evidence (4 Dec 2026): the full DAG run for 2026-01-14 incl. `build_survey_comment_sentiment`
and the real `dq_gold_gate` is green: `docs/img/airflow_2026-01-14_gold_nlp_green.png`.

## 8. Limitations
- English lexicon only; sarcasm and domain idioms are not detected.
- The comments are synthetic, so there is no labelled ground truth; quality is shown by the
  unit tests on hand-written cases and by the traceable `positive_terms` / `negative_terms`.
- Topic = single best keyword group; a comment about two topics is counted once.
