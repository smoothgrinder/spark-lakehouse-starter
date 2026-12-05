"""Parameterized daily Medallion Lakehouse DAG.

Wired end-to-end: landing-file sensing for all daily datasets, the complete Bronze
layer (all 10 datasets), the Bronze DQ gate, all Silver jobs (`clients`,
`employees_scd2`, `timesheets`, `fx_rates`, `invoices_expenses`, `crm_events`,
`surveys`) and the Silver DQ gate. Gold tasks: `gold_department_finance` and the NLP
bonus mart `gold_survey_comment_sentiment`, both checked by the real `dq_gold_gate`.
The other Gold marts and the reporting refresh are `EmptyOperator` placeholders matching
the dependency graph in `docs/STUDENT_ASSIGNMENT.md` (Section 4.4); each further mart is
added to `GOLD_GATE_TABLES` in the PR that builds it.
"""

from __future__ import annotations

import logging
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.empty import EmptyOperator
from airflow.utils.task_group import TaskGroup

logger = logging.getLogger(__name__)


def _on_task_failure(context: dict) -> None:
    """Log structured failure context for Airflow task alerts/troubleshooting."""
    ti = context.get("task_instance")
    exc = context.get("exception")
    logger.error(
        "Task failed: dag_id=%s task_id=%s logical_date=%s run_id=%s error=%s",
        getattr(ti, "dag_id", None),
        getattr(ti, "task_id", None),
        context.get("ds"),
        context.get("run_id"),
        exc,
    )


# Silver tables whose audit records the `dq_silver_gate` currently requires.
SILVER_GATE_TABLES: tuple[str, ...] = (
    "silver_clients",
    "silver_employees_scd2",
    "silver_timesheets",
    "silver_fx_rates_daily",
    "silver_projects",
    "silver_invoices",
    "silver_expenses",
    "silver_crm_events",
    "silver_survey_responses",
    "silver_survey_answers",
)

# Gold tables whose audit records the `dq_gold_gate` requires. While empty, the gate is a
# no-op placeholder; add each mart here in the PR that builds it
# (full list: `dq.gate.REQUIRED_TABLES["gold"]`).
GOLD_GATE_TABLES: tuple[str, ...] = (
    "gold_department_finance",
    "gold_survey_comment_sentiment",
)

SPARK_SUBMIT = 'spark-submit --master "${SPARK_MASTER_URL:-spark://spark-master:7077}" '
RUN_ARGS = '--batch-date "{{ ds }}" --run-id "{{ run_id }}"'

# Fails fast (with a readable list) when a mandatory landing file for `{{ ds }}` is
# missing. `fx_rates` is weekday-only; `employee_surveys` is pulse-only (not required).
SENSE_LANDING_FILES = """
L="${LANDING_ROOT:-/opt/workspace/data/landing}"
D="{{ ds }}"
missing=0
for f in clients/clients.csv projects/projects.csv survey_questions/survey_questions.json; do
  [ -f "$L/$f" ] || { echo "MISSING full-load file: $f"; missing=1; }
done
for d in employees timesheets invoices expenses crm_events; do
  ls "$L/$d/date=$D/"part-* >/dev/null 2>&1 || { echo "MISSING $d for $D"; missing=1; }
done
if [ "$(date -d "$D" +%u)" -le 5 ]; then
  ls "$L/fx_rates/date=$D/"part-* >/dev/null 2>&1 || { echo "MISSING fx_rates for $D"; missing=1; }
else
  echo "fx_rates: $D is a weekend day, no file expected"
fi
if [ "$missing" -eq 0 ]; then echo "All mandatory landing files present for $D"; fi
exit "$missing"
"""


def _silver_task(job: str) -> BashOperator:
    """Silver transformation task for `spark_jobs/silver/<job>.py` (one `batch_date`)."""
    return BashOperator(
        task_id=job,
        bash_command=SPARK_SUBMIT + f"/opt/workspace/spark_jobs/silver/{job}.py " + RUN_ARGS,
    )


def _gold_task(job: str) -> BashOperator:
    """Gold mart task for `spark_jobs/gold/<job>.py` (rebuild as of `batch_date`)."""
    return BashOperator(
        task_id=job,
        bash_command=SPARK_SUBMIT + f"/opt/workspace/spark_jobs/gold/{job}.py " + RUN_ARGS,
    )


def _bronze_task(job: str) -> BashOperator:
    """Bronze ingestion task for `spark_jobs/bronze/<job>.py` (one `batch_date`)."""
    return BashOperator(
        task_id=job,
        bash_command=SPARK_SUBMIT + f"/opt/workspace/spark_jobs/bronze/{job}.py " + RUN_ARGS,
    )


DEFAULT_ARGS = {
    "owner": "data-engineering",
    "depends_on_past": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=2),
    "execution_timeout": timedelta(minutes=30),
    "on_failure_callback": _on_task_failure,
}


with DAG(
    dag_id="medallion_daily_pipeline",
    description="Parameterized daily Medallion Lakehouse pipeline (starter scaffold)",
    default_args=DEFAULT_ARGS,
    schedule="@daily",
    start_date=datetime(2026, 1, 1),
    catchup=False,
    max_active_runs=1,
    max_active_tasks=2,  # local stack: 2 worker cores, keep at most 2 Spark drivers at once
    tags=["lakehouse", "medallion", "spark"],
) as dag:
    sense_landing_files = BashOperator(
        task_id="sense_landing_files",
        bash_command=SENSE_LANDING_FILES,
    )

    with TaskGroup(group_id="bronze_ingest") as bronze_ingest:
        # One task per domain, running in parallel; each job audits its tables and fails
        # on hard Bronze DQ violations (e.g. a missing mandatory daily partition).
        ingest_clients = _bronze_task("ingest_clients")
        ingest_reference = _bronze_task("ingest_reference")
        ingest_hr = _bronze_task("ingest_hr")
        ingest_finance = _bronze_task("ingest_finance")
        ingest_crm_surveys = _bronze_task("ingest_crm_surveys")

    # Bronze DQ gate: all 10 Bronze tables must have audit records for `{{ ds }}` and no
    # ERROR check may have failed (weekend fx_rates / non-wave surveys are logged as PASS).
    dq_bronze_gate = BashOperator(
        task_id="dq_bronze_gate",
        bash_command=SPARK_SUBMIT + "/opt/workspace/dq/gate.py --layer bronze " + RUN_ARGS,
        retries=0,
    )

    with TaskGroup(group_id="silver_transform") as silver_transform:
        # Dimensions & FX rates
        transform_clients = _silver_task("transform_clients")
        # HR: SCD2 dimension first, timesheets need the current termination dates from it.
        transform_employees_scd2 = _silver_task("transform_employees_scd2")
        transform_fx_rates = _silver_task("transform_fx_rates")

        # Facts & Surveys (depend on conformed dimensions / FX rates)
        transform_timesheets = _silver_task("transform_timesheets")
        # Finance (Role B): silver_projects + invoices + expenses; reads silver_fx_rates_daily.
        transform_invoices_expenses = _silver_task("transform_invoices_expenses")
        # CRM: broadcast join with silver_clients (skew strategy, docs/skew_evidence.md).
        transform_crm_events = _silver_task("transform_crm_events")
        # Surveys: responses + exploded answers; 0 rows on non-wave days is a valid result.
        transform_surveys = _silver_task("transform_surveys")

        transform_employees_scd2 >> transform_timesheets
        transform_fx_rates >> transform_invoices_expenses
        transform_clients >> transform_crm_events

    # Silver DQ gate: fails on any ERROR/FAIL in `dq_audit_results` for `{{ ds }}` or when a
    # required table has no audit rows. Extend SILVER_GATE_TABLES as Silver jobs are implemented
    # (full list: `dq.gate.REQUIRED_TABLES["silver"]`).
    dq_silver_gate = BashOperator(
        task_id="dq_silver_gate",
        bash_command=(
            SPARK_SUBMIT
            + "/opt/workspace/dq/gate.py --layer silver "
            + RUN_ARGS
            + f' --tables "{",".join(SILVER_GATE_TABLES)}"'
        ),
        retries=0,
    )

    with TaskGroup(group_id="gold_marts") as gold_marts:
        # TODO: Replace placeholders with parallel Gold mart PySpark tasks.
        gold_project_profitability_todo = EmptyOperator(task_id="gold_project_profitability_todo")
        # Department expenses, point-in-time headcount and billable utilization (B5).
        build_department_finance = _gold_task("build_department_finance")
        gold_client_engagement_todo = EmptyOperator(task_id="gold_client_engagement_todo")
        gold_hr_enps_analytics_todo = EmptyOperator(task_id="gold_hr_enps_analytics_todo")
        gold_employee_churn_features_todo = EmptyOperator(
            task_id="gold_employee_churn_features_todo"
        )
        # NLP bonus (Role D): sentiment & topics of survey comments, rebuilt every day.
        build_survey_comment_sentiment = _gold_task("build_survey_comment_sentiment")

    # Gold DQ gate: same mechanism as the Silver gate (fails on ERROR/FAIL or missing audit
    # rows of the tables in GOLD_GATE_TABLES); a placeholder until the first mart exists.
    if GOLD_GATE_TABLES:
        dq_gold_gate = BashOperator(
            task_id="dq_gold_gate",
            bash_command=(
                SPARK_SUBMIT
                + "/opt/workspace/dq/gate.py --layer gold "
                + RUN_ARGS
                + f' --tables "{",".join(GOLD_GATE_TABLES)}"'
            ),
            retries=0,
        )
    else:
        dq_gold_gate = EmptyOperator(task_id="dq_gold_gate")

    # TODO: Implement reporting cache/view refresh or verification check if applicable.
    refresh_reporting_layer = EmptyOperator(task_id="refresh_reporting_layer")

    (
        sense_landing_files
        >> bronze_ingest
        >> dq_bronze_gate
        >> silver_transform
        >> dq_silver_gate
        >> gold_marts
        >> dq_gold_gate
        >> refresh_reporting_layer
    )
