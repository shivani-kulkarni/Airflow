"""Simple Hello World DAG demonstrating basic Airflow concepts."""

from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.bash import BashOperator

default_args = {
    "owner": "airflow",
    "depends_on_past": False,
    "email_on_failure": False,
    "email_on_retry": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
}

with DAG(
    dag_id="hello_world",
    default_args=default_args,
    description="A simple Hello World DAG",
    schedule="@daily",
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=["example", "hello_world"],
) as dag:

    def print_hello():
        print("Hello from Airflow!")
        return "Hello World"

    def print_date(**context):
        execution_date = context["execution_date"]
        print(f"Execution date: {execution_date}")
        return str(execution_date)

    hello_task = PythonOperator(
        task_id="hello_task",
        python_callable=print_hello,
    )

    date_task = PythonOperator(
        task_id="print_date",
        python_callable=print_date,
    )

    bash_task = BashOperator(
        task_id="bash_hello",
        bash_command='echo "Hello from Bash! Running on $(hostname)"',
    )

    hello_task >> date_task >> bash_task
