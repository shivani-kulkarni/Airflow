"""Data quality checks DAG demonstrating branching and conditional logic."""

from datetime import datetime, timedelta
from random import randint

from airflow import DAG
from airflow.operators.python import PythonOperator, BranchPythonOperator
from airflow.operators.empty import EmptyOperator

default_args = {
    "owner": "airflow",
    "depends_on_past": False,
    "email_on_failure": False,
    "email_on_retry": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
}

QUALITY_THRESHOLD = 0.95


def check_data_quality(**context):
    """Simulate a data quality check returning a score."""
    # Simulate a quality score between 0.80 and 1.00
    score = randint(80, 100) / 100
    print(f"Data quality score: {score:.2f}")
    context["ti"].xcom_push(key="quality_score", value=score)
    return score


def route_on_quality(**context):
    """Branch based on the quality score."""
    score = context["ti"].xcom_pull(key="quality_score", task_ids="check_quality")
    if score >= QUALITY_THRESHOLD:
        return "quality_passed"
    return "quality_failed"


def handle_quality_passed(**context):
    score = context["ti"].xcom_pull(key="quality_score", task_ids="check_quality")
    print(f"Quality check PASSED with score {score:.2f}. Proceeding to process data.")


def handle_quality_failed(**context):
    score = context["ti"].xcom_pull(key="quality_score", task_ids="check_quality")
    print(
        f"Quality check FAILED with score {score:.2f} "
        f"(threshold: {QUALITY_THRESHOLD:.2f}). Alerting team."
    )


def process_data(**context):
    print("Processing high-quality data...")


with DAG(
    dag_id="data_quality_checks",
    default_args=default_args,
    description="Data quality DAG with branching logic",
    schedule="@daily",
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=["data_quality", "branching"],
) as dag:

    start = EmptyOperator(task_id="start")

    check_quality = PythonOperator(
        task_id="check_quality",
        python_callable=check_data_quality,
    )

    branch = BranchPythonOperator(
        task_id="route_quality",
        python_callable=route_on_quality,
    )

    quality_passed = PythonOperator(
        task_id="quality_passed",
        python_callable=handle_quality_passed,
    )

    quality_failed = PythonOperator(
        task_id="quality_failed",
        python_callable=handle_quality_failed,
    )

    process = PythonOperator(
        task_id="process_data",
        python_callable=process_data,
        trigger_rule="none_failed_min_one_success",
    )

    end = EmptyOperator(task_id="end", trigger_rule="none_failed_min_one_success")

    start >> check_quality >> branch
    branch >> [quality_passed, quality_failed]
    quality_passed >> process >> end
    quality_failed >> end
