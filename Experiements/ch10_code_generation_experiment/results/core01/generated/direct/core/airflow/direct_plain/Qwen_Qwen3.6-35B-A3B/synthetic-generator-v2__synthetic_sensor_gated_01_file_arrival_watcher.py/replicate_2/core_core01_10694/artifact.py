from datetime import datetime, timedelta
import os
import pandas as pd
from airflow import DAG
from airflow.sensors.filesystem import FileSensor
from airflow.operators.python import PythonOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook

default_args = {
    "owner": "airflow",
    "start_date": datetime(2024, 1, 1),
    "schedule_interval": "@daily",
    "catchup": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
}

with DAG(
    dag_id="file_arrival_watcher",
    default_args=default_args,
    description="Wait for a dated transaction file to arrive, validate its schema, and load the validated data into PostgreSQL.",
    schedule_interval="@daily",
    catchup=False,
    tags=["batch", "sensor_gated"],
) as dag:

    wait_for_file = FileSensor(
        task_id="wait_for_file",
        filepath="/data/incoming/transactions_{{ ds_nodash }}.csv",
        poke_interval=30,
        timeout=86400,
        mode="poke",
    )

    def validate_schema_callable(**kwargs):
        ds_nodash = kwargs.get("ds_nodash", kwargs["execution_date"].strftime("%Y%m%d"))
        file_path = f"/data/incoming/transactions_{ds_nodash}.csv"
        if not os.path.exists(file_path):
            raise FileNotFoundError(f"File not found: {file_path}")
        df = pd.read_csv(file_path)
        required_columns = {"id", "amount", "transaction_date"}
        if not required_columns.issubset(df.columns):
            raise ValueError(f"Schema validation failed. Expected: {required_columns}, Found: {set(df.columns)}")
        return {"validation_result": "passed", "row_count": len(df)}

    validate_schema = PythonOperator(
        task_id="validate_schema",
        python_callable=validate_schema_callable,
    )

    def load_db_callable(**kwargs):
        ds_nodash = kwargs.get("ds_nodash", kwargs["execution_date"].strftime("%Y%m%d"))
        file_path = f"/data/incoming/transactions_{ds_nodash}.csv"
        df = pd.read_csv(file_path)
        hook = PostgresHook(postgres_conn_id="postgres_default")
        conn = hook.get_conn()
        df.to_sql("public.transactions", conn, if_exists="append", index=False)
        return {"load_status": "success", "rows_loaded": len(df)}

    load_db = PythonOperator(
        task_id="load_db",
        python_callable=load_db_callable,
    )

    wait_for_file >> validate_schema >> load_db