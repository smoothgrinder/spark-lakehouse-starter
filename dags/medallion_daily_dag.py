"""Parameterized daily Medallion Lakehouse DAG skeleton.

Reference pipeline (`clients` Bronze -> Silver) is wired end-to-end.
Remaining domain tasks, DQ gates, Gold marts, and reporting refresh are
scaffolded as `EmptyOperator` TODO placeholders matching the dependency graph
in `docs/STUDENT_ASSIGNMENT.md` (Section 4.4).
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


DEFAULT_ARGS = {
    "owner": "data-engineering",
    "depends_on_past": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=2),
    "execution_timeout": timedelta(minutes=30),
    "on_failure_callback": _on_task_failure,
}


def _spark_submit_cmd(script_path: str, *, include_run_id: bool = False) -> str:
    """Build a parameterized `spark-submit` command for Airflow BashOperator."""
    # Keep dirs created by Airflow driver (uid 50000) writable by Spark workers (uid 185).
    cmd = (
        "umask 000 && spark-submit "
        '--master "${SPARK_MASTER_URL:-spark://spark-master:7077}" '
        "--conf spark.hadoop.fs.permissions.umask-mode=000 "
        f'{script_path} --batch-date "{{{{ ds }}}}"'
    )
    if include_run_id:
        cmd += ' --run-id "{{ run_id }}"'
    return cmd


with DAG(
    dag_id="medallion_daily_pipeline",
    description="Parameterized daily Medallion Lakehouse pipeline (starter scaffold)",
    default_args=DEFAULT_ARGS,
    schedule="@daily",
    start_date=datetime(2026, 1, 1),
    catchup=False,
    max_active_runs=1,
    tags=["lakehouse", "medallion", "spark"],
) as dag:
    sense_landing_files = BashOperator(
        task_id="sense_landing_files",
        bash_command=(
            'ROOT="${LANDING_ROOT:-/opt/workspace/data/landing}"\n'
            'case "$ROOT" in\n'
            "  s3a://*|s3://*)\n"
            '    echo "Remote object-store landing root ($ROOT); skipping local file checks."\n'
            "    exit 0\n"
            "    ;;\n"
            "esac\n"
            "for f in \\\n"
            '  "$ROOT/clients/clients.csv" \\\n'
            '  "$ROOT/projects/projects.csv" \\\n'
            '  "$ROOT/survey_questions/survey_questions.json" \\\n'
            '  "$ROOT/employees/date={{ ds }}/part-000.csv" \\\n'
            '  "$ROOT/timesheets/date={{ ds }}/part-000.parquet" \\\n'
            '  "$ROOT/invoices/date={{ ds }}/part-000.jsonl" \\\n'
            '  "$ROOT/expenses/date={{ ds }}/part-000.csv" \\\n'
            '  "$ROOT/crm_events/date={{ ds }}/part-000.jsonl"\n'
            "do\n"
            '  test -f "$f" || { echo "Missing required landing file: $f"; exit 1; }\n'
            "done\n"
            'dow=$(date -d "{{ ds }}" +%u)\n'
            'if [ "$dow" -le 5 ]; then\n'
            '  fx_file="$ROOT/fx_rates/date={{ ds }}/part-000.json"\n'
            '  test -f "$fx_file" || { echo "Missing weekday fx_rates file: $fx_file"; exit 1; }\n'
            "else\n"
            '  echo "Weekend ({{ ds }}, dow=$dow): skipping fx_rates landing check."\n'
            "fi"
        ),
    )

    with TaskGroup(group_id="bronze_ingest") as bronze_ingest:
        ingest_clients = BashOperator(
            task_id="ingest_clients",
            bash_command=_spark_submit_cmd("/opt/workspace/spark_jobs/bronze/ingest_clients.py"),
        )
        ingest_reference = BashOperator(
            task_id="ingest_reference",
            bash_command=_spark_submit_cmd("/opt/workspace/spark_jobs/bronze/ingest_reference.py"),
        )
        ingest_hr = BashOperator(
            task_id="ingest_hr",
            bash_command=_spark_submit_cmd("/opt/workspace/spark_jobs/bronze/ingest_hr.py"),
        )
        ingest_finance = BashOperator(
            task_id="ingest_finance",
            bash_command=_spark_submit_cmd("/opt/workspace/spark_jobs/bronze/ingest_finance.py"),
        )
        ingest_crm_surveys = BashOperator(
            task_id="ingest_crm_surveys",
            bash_command=_spark_submit_cmd(
                "/opt/workspace/spark_jobs/bronze/ingest_crm_surveys.py"
            ),
        )

    dq_bronze_gate = BashOperator(
        task_id="dq_bronze_gate",
        bash_command=_spark_submit_cmd("/opt/workspace/dq/bronze_gate.py", include_run_id=True),
    )

    with TaskGroup(group_id="silver_transform") as silver_transform:
        # Dimensions, reference & FX rates
        transform_clients = BashOperator(
            task_id="transform_clients",
            bash_command=_spark_submit_cmd(
                "/opt/workspace/spark_jobs/silver/transform_clients.py",
                include_run_id=True,
            ),
        )
        transform_reference = BashOperator(
            task_id="transform_reference",
            bash_command=_spark_submit_cmd(
                "/opt/workspace/spark_jobs/silver/transform_reference.py",
                include_run_id=True,
            ),
        )
        transform_employees_scd2 = BashOperator(
            task_id="transform_employees_scd2",
            bash_command=_spark_submit_cmd(
                "/opt/workspace/spark_jobs/silver/transform_employees_scd2.py",
                include_run_id=True,
            ),
        )
        transform_fx_rates = BashOperator(
            task_id="transform_fx_rates",
            bash_command=_spark_submit_cmd(
                "/opt/workspace/spark_jobs/silver/transform_fx_rates.py",
                include_run_id=True,
            ),
        )

        # Facts & Surveys (depend on conformed dimensions / reference / FX rates)
        transform_timesheets = BashOperator(
            task_id="transform_timesheets",
            bash_command=_spark_submit_cmd(
                "/opt/workspace/spark_jobs/silver/transform_timesheets.py",
                include_run_id=True,
            ),
        )
        transform_invoices_expenses = BashOperator(
            task_id="transform_invoices_expenses",
            bash_command=_spark_submit_cmd(
                "/opt/workspace/spark_jobs/silver/transform_invoices_expenses.py",
                include_run_id=True,
            ),
        )
        transform_crm_events = BashOperator(
            task_id="transform_crm_events",
            bash_command=_spark_submit_cmd(
                "/opt/workspace/spark_jobs/silver/transform_crm_events.py",
                include_run_id=True,
            ),
        )
        transform_surveys = BashOperator(
            task_id="transform_surveys",
            bash_command=_spark_submit_cmd(
                "/opt/workspace/spark_jobs/silver/transform_surveys.py",
                include_run_id=True,
            ),
        )

        transform_clients >> transform_reference
        transform_employees_scd2 >> transform_timesheets
        [transform_fx_rates, transform_reference] >> transform_invoices_expenses
        transform_clients >> transform_crm_events

    dq_silver_gate = BashOperator(
        task_id="dq_silver_gate",
        bash_command=_spark_submit_cmd("/opt/workspace/dq/silver_gate.py", include_run_id=True),
    )

    with TaskGroup(group_id="gold_marts") as gold_marts:
        # TODO: Replace placeholders with parallel Gold mart PySpark tasks.
        gold_project_profitability_todo = EmptyOperator(task_id="gold_project_profitability_todo")
        gold_department_finance_todo = EmptyOperator(task_id="gold_department_finance_todo")
        gold_client_engagement_todo = EmptyOperator(task_id="gold_client_engagement_todo")
        gold_hr_enps_analytics_todo = EmptyOperator(task_id="gold_hr_enps_analytics_todo")
        gold_employee_churn_features_todo = EmptyOperator(
            task_id="gold_employee_churn_features_todo"
        )

    # TODO: Wire Gold DQ gate validating Gold mart schemas, primary keys & KPI sanity bounds.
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
