"""Apache Airflow DAG for the GeoPulse end-to-end mobility ETL pipeline.

Runs the existing pipeline orchestrator as one reliable Airflow task.
The orchestrator handles preprocessing, catchments, spatial joins,
visit detection, mobility analytics, cannibalization, and quality audit.
"""

from datetime import datetime, timedelta

try:
    from airflow import DAG
    from airflow.exceptions import AirflowException
    from airflow.operators.python import PythonOperator
    AIRFLOW_AVAILABLE = True
except ImportError:
    AIRFLOW_AVAILABLE = False
    DAG = None

    class AirflowException(RuntimeError):
        """Fallback exception when Airflow is not installed."""


def run_geopulse_pipeline(**context):
    """Execute the complete pipeline and report failures to Airflow."""
    from src.member1_data_eng.pipeline.pipeline_orchestrator import (
        GeoPulsePipelineOrchestrator,
    )

    orchestrator = GeoPulsePipelineOrchestrator()
    summary = orchestrator.run_pipeline(
        run_generation=False,
        fail_fast=True,
    )

    result = summary.to_dict()

    if summary.overall_status != "SUCCESS" or summary.stages_failed > 0:
        raise AirflowException(
            f"GeoPulse pipeline failed: "
            f"{summary.stages_failed} failed stages. "
            f"Execution ID: {summary.execution_id}"
        )

    return result


default_args = {
    "owner": "data_engineering",
    "depends_on_past": False,
    "email_on_failure": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
}

dag = None

if AIRFLOW_AVAILABLE:
    with DAG(
        dag_id="geopulse_daily_mobility_etl",
        default_args=default_args,
        description="Daily end-to-end GeoPulse retail mobility ETL pipeline",
        schedule="0 2 * * *",
        start_date=datetime(2026, 1, 1),
        catchup=False,
        max_active_runs=1,
        tags=["geopulse", "spatial", "retail_mobility"],
    ) as dag:

        run_pipeline_task = PythonOperator(
            task_id="run_end_to_end_mobility_pipeline",
            python_callable=run_geopulse_pipeline,
        )
