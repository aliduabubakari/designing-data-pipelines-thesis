from datetime import datetime, timedelta
import os
from airflow import DAG
from airflow.sensors.filesystem import FileSensor
from airflow.operators.python import PythonOperator
import pandas as pd
from sqlalchemy import create_engine

default_args = {
    "owner": "airflow",
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
}

with DAG(
    dag_id="file_arrival_watcher",
    default_args=default_args,
    schedule_interval="@daily",
    start_date=datetime(2024, 1, 1),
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

    def validate_schema(**context):
        ds_nodash = context.get("ds_nodash", "unknown")
        file_path = f"/data/incoming/transactions_{ds_nodash}.csv"
        if not os.path.exists(file_path):
            raise FileNotFoundError(f"File not found: {file_path}")
        df = pd.read_csv(file_path)
        required_cols = {"transaction_id", "amount", "date"}
        if not required_cols.issubset(df.columns):
            missing = required_cols - set(df.columns)
            raise ValueError(f"Schema validation failed. Missing columns: {missing}")
        return {"status": "valid", "rows": len(df)}

    validate_schema_task = PythonOperator(
        task_id="validate_schema",
        python_callable=validate_schema,
    )

    def load_db(**context):
        ds_nodash = context.get("ds_nodash", "unknown")
        file_path = f"/data/incoming/transactions_{ds_nodash}.csv"
        df = pd.read_csv(file_path)
        engine = create_engine("postgresql://user:password@localhost:5432/dbname")
        df.to_sql("public.transactions", engine, if_exists="append", index=False)
        return {"status": "loaded", "rows": len(df)}

    load_db_task = PythonOperator(
        task_id="load_db",
        python_callable=load_db,
    )

    wait_for_file >> validate_schema_task >> load_db_task