# Churn model (bonus)

Predicts which employees leave within 90 days after the 2026-01-17 snapshot.

| Part | Where |
| :--- | :--- |
| Features and label | `spark_jobs/gold/build_employee_churn_features.py` → `gold/gold_employee_churn_features` |
| Training and evaluation | `spark_jobs/gold/train_churn_model.py` → `gold/churn_model_metrics` |
| Dashboard tab | `reporting/views/churn.py` |

## How to run

The Spark image needs scikit-learn, so rebuild it once. The survey, HR and timesheet Silver tables must
be loaded, and the label is only complete from batch date 2026-04-17. The job is started by hand and is
not part of the daily DAG.

```bash
docker compose up -d --build
docker compose exec spark-master spark-submit --master spark://spark-master:7077 \
  /opt/workspace/spark_jobs/gold/build_employee_churn_features.py --batch-date 2026-07-19
docker compose exec spark-master spark-submit --master spark://spark-master:7077 \
  /opt/workspace/spark_jobs/gold/train_churn_model.py --batch-date 2026-07-19
```

## Results (200 dev days)

1,200 employees, 40 leavers (3.3 %). A second run gives identical numbers.

| Metric | Logistic regression (main) | Random forest |
| :--- | ---: | ---: |
| **ROC-AUC, cross-validated** | **0.757** (± 0.069) | 0.761 (± 0.091) |
| ROC-AUC, one stratified 75/25 split | 0.865 | 0.832 |
| Average precision, cross-validated | 0.175 | 0.235 |
| Leavers found in the top 20 % risk | 52 % | 55 % |

± is the standard deviation over the 25 test folds. The two models are equally good within that
spread, so the simpler one is the main model.

Top 10 features (drop in ROC-AUC when the column is shuffled): `months_since_promotion` 0.080,
`compa_ratio` 0.063, `q05` career growth 0.037, `enps_score` 0.027, `work_mode` 0.017, `q02` work-life
balance 0.011, `q08` 0.009, `tenure_years` 0.007, `weekend_work_days` 0.006, `has_survey_response` 0.004.
Only the first five stand out; the rest are smaller than their own spread between folds.

## Decisions

- **No leakage.** Features use only data up to the snapshot. The label columns, `snapshot_date`,
  `emp_id` and `manager_id` are never features. Filling, scaling and encoding are fitted on the training
  folds only.
- **Cross-validation is the headline, not the single split.** The split has only 10 leavers in the test
  set. Over 12 random seeds its ROC-AUC ranged from 0.62 to 0.87, so 0.865 is a lucky split.
- **Class weights** offset the few leavers. The model's output is therefore a ranking of risk, not a
  probability.
- **No tuning.** The model settings are fixed in the code.

## Limits

- 40 leavers is a small sample, so small differences between models or features mean nothing.
- Importance shows what the model uses, not what causes people to leave.
- It is not yet tested on a later period. The 70-day holdout can do that only with a new snapshot.
- No per-employee predictions are stored or shown.
