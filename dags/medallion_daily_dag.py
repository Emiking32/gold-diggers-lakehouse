"""Daily Bronze and Silver pipeline with downstream Gold placeholders."""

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


def _spark_task(task_id: str, script: str, extra_args: str = "") -> BashOperator:
    return BashOperator(
        task_id=task_id,
        bash_command=(
            'spark-submit --master "${SPARK_MASTER_URL:-spark://spark-master:7077}" '
            f'/opt/workspace/{script} --batch-date "{{{{ ds }}}}" {extra_args}'
        ),
    )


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
        bash_command='python /opt/workspace/scripts/check_landing_batch.py "{{ ds }}"',
    )
    run_arg = '--run-id "{{ run_id }}"'
    with TaskGroup(group_id="bronze_ingest") as bronze_ingest:
        for domain in ("clients", "reference", "hr", "finance", "crm_surveys"):
            _spark_task(f"ingest_{domain}", f"spark_jobs/bronze/ingest_{domain}.py")

    dq_bronze_gate = _spark_task(
        "dq_bronze_gate", "dq/run_gate.py", f"--layer bronze {run_arg}"
    )

    with TaskGroup(group_id="silver_transform") as silver_transform:
        clients = _spark_task(
            "transform_clients", "spark_jobs/silver/transform_clients.py", run_arg
        )
        projects = _spark_task(
            "transform_projects", "spark_jobs/silver/transform_projects.py"
        )
        employees = _spark_task(
            "transform_employees_scd2",
            "spark_jobs/silver/transform_employees_scd2.py",
            run_arg,
        )
        fx = _spark_task(
            "transform_fx_rates", "spark_jobs/silver/transform_fx_rates.py", run_arg
        )
        timesheets = _spark_task(
            "transform_timesheets",
            "spark_jobs/silver/transform_timesheets.py",
            run_arg,
        )
        finance = _spark_task(
            "transform_invoices_expenses",
            "spark_jobs/silver/transform_invoices_expenses.py",
            run_arg,
        )
        crm = _spark_task(
            "transform_crm_events", "spark_jobs/silver/transform_crm_events.py", run_arg
        )
        _spark_task(
            "transform_surveys", "spark_jobs/silver/transform_surveys.py", run_arg
        )

        clients >> [projects, crm, fx]
        [employees, projects] >> timesheets
        [fx, projects] >> finance

    dq_silver_gate = _spark_task(
        "dq_silver_gate", "dq/run_gate.py", f"--layer silver {run_arg}"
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
