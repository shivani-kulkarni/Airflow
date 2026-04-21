"""ETL pipeline DAG demonstrating extract, transform, and load pattern."""

from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.utils.task_group import TaskGroup

default_args = {
    "owner": "airflow",
    "depends_on_past": False,
    "email_on_failure": False,
    "email_on_retry": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
}


def extract_data(**context):
    """Simulate extracting data from a source system."""
    sample_data = [
        {"id": 1, "name": "Alice", "amount": 100.50},
        {"id": 2, "name": "Bob", "amount": 250.75},
        {"id": 3, "name": "Charlie", "amount": 75.00},
        {"id": 4, "name": "Diana", "amount": 500.25},
    ]
    print(f"Extracted {len(sample_data)} records")
    context["ti"].xcom_push(key="raw_data", value=sample_data)
    return sample_data


def validate_data(**context):
    """Validate the extracted data for quality."""
    raw_data = context["ti"].xcom_pull(key="raw_data", task_ids="extract.extract_data")
    if not raw_data:
        raise ValueError("No data extracted")

    valid_records = [r for r in raw_data if r.get("amount", 0) > 0]
    invalid_count = len(raw_data) - len(valid_records)
    print(f"Validated {len(valid_records)} records, skipped {invalid_count} invalid")
    context["ti"].xcom_push(key="valid_data", value=valid_records)
    return valid_records


def transform_data(**context):
    """Apply business logic transformations to the data."""
    valid_data = context["ti"].xcom_pull(key="valid_data", task_ids="extract.validate_data")
    transformed = []
    for record in valid_data:
        transformed.append({
            **record,
            "name": record["name"].upper(),
            "amount_cents": int(record["amount"] * 100),
            "processed_at": datetime.utcnow().isoformat(),
        })
    print(f"Transformed {len(transformed)} records")
    context["ti"].xcom_push(key="transformed_data", value=transformed)
    return transformed


def load_data(**context):
    """Simulate loading transformed data to a destination."""
    transformed_data = context["ti"].xcom_pull(
        key="transformed_data", task_ids="transform.transform_data"
    )
    total_amount = sum(r["amount_cents"] for r in transformed_data) / 100
    print(f"Loading {len(transformed_data)} records to destination")
    print(f"Total amount: ${total_amount:.2f}")
    return {"records_loaded": len(transformed_data), "total_amount": total_amount}


def send_notification(**context):
    """Send a notification upon successful pipeline completion."""
    load_result = context["ti"].xcom_pull(task_ids="load.load_data")
    print(
        f"ETL pipeline completed successfully. "
        f"Loaded {load_result['records_loaded']} records "
        f"totalling ${load_result['total_amount']:.2f}"
    )


with DAG(
    dag_id="etl_pipeline",
    default_args=default_args,
    description="ETL pipeline: extract, validate, transform, load",
    schedule="@hourly",
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=["etl", "pipeline"],
) as dag:

    with TaskGroup("extract") as extract_group:
        extract = PythonOperator(
            task_id="extract_data",
            python_callable=extract_data,
        )

        validate = PythonOperator(
            task_id="validate_data",
            python_callable=validate_data,
        )

        extract >> validate

    with TaskGroup("transform") as transform_group:
        transform = PythonOperator(
            task_id="transform_data",
            python_callable=transform_data,
        )

    with TaskGroup("load") as load_group:
        load = PythonOperator(
            task_id="load_data",
            python_callable=load_data,
        )

    notify = PythonOperator(
        task_id="send_notification",
        python_callable=send_notification,
    )

    extract_group >> transform_group >> load_group >> notify
