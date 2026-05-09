from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.sensors.filesystem import FileSensor
import pandas as pd
from sqlalchemy import create_engine


def validate_schema(**context):
    file_path = context["templates_dict"]["file_path"]
    df = pd.read_csv(file_path)
    expected_columns = {"transaction_id", "amount", "timestamp", "customer_id"}
    actual_columns = set(df.columns)
    if not expected_columns.issubset(actual_columns):
        missing = expected_columns - actual_columns
        raise ValueError(f"Missing columns in file: {missing}")
    # Additional validation logic can be added here
    return "schema_valid"


def load_db(**context):
    file_path = context["templates_dict"]["file_path"]
    engine = create_engine("postgresql://user:password@localhost:5432/mydb")
    df = pd.read_csv(file_path)
    df.to_sql("transactions", engine, schema="public", if_exists="append", index=False)


default_args = {
    "owner": "airflow",
    "depends_on_past": False,
    "email_on_failure": False,
    "email_on_retry": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
}

with DAG(
    dag_id="file_arrival_watcher",
    default_args=default_args,
    description="Wait for a dated transaction file to arrive, validate its schema, and load into PostgreSQL.",
    schedule_interval="@daily",
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=["synthetic-generator-v2"],
) as dag:

    wait_for_file = FileSensor(
        task_id="wait_for_file",
        filepath="/data/incoming/transactions_{{ ds_nodash }}.csv",
        poke_interval=30,
        timeout=86400,
        mode="poke",
    )

    validate_schema_task = PythonOperator(
        task_id="validate_schema",
        python_callable=validate_schema,
        templates_dict={"file_path": "/data/incoming/transactions_{{ ds_nodash }}.csv"},
    )

    load_db_task = PythonOperator(
        task_id="load_db",
        python_callable=load_db,
        templates_dict={"file_path": "/data/incoming/transactions_{{ ds_nodash }}.csv"},
    )

    wait_for_file >> validate_schema_task >> load_db_task