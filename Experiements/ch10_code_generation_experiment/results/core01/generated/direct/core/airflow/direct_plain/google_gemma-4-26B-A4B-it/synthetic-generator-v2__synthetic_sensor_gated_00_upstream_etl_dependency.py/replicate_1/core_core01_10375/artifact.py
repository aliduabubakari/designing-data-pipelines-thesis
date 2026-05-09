from datetime import datetime, timedelta
from airflow import DAG
from airflow.sensors.external_task import ExternalTaskSensor
from airflow.operators.python import PythonOperator
import logging

# Default arguments for the DAG
default_args = {
    'owner': 'sales_data_team',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 2,
    'retry_delay': timedelta(minutes=5),
}

def load_sales_csv_callable(**kwargs):
    """
    Simulates loading aggregated sales CSV data produced by the upstream workflow.
    In a real scenario, this might involve reading from S3, GCS, or a local filesystem.
    """
    logging.info("Starting load_sales_csv task.")
    # Logic to load 'aggregated_sales_csv' would go here
    logging.info("Successfully loaded 'aggregated_sales_csv' into 'validated_sales_data'.")
    return "validated_sales_data"

def generate_dashboard_callable(**kwargs):
    """
    Simulates generating an executive dashboard from the validated sales data.
    """
    logging.info("Starting generate_dashboard task.")
    # Logic to process 'validated_sales_data' and create 'executive_dashboard' would go here
    logging.info("Successfully generated 'executive_dashboard'.")
    return "executive_dashboard"

with DAG(
    dag_id='synthetic-generator-v2__synthetic_sensor_gated_00_upstream_etl_dependency',
    default_args=default_args,
    description='Wait for an upstream daily sales aggregation workflow, then load its output and generate an executive dashboard.',
    schedule_interval='@daily',
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=['sales', 'reporting'],
) as dag:

    # 1. wait_for_sales_aggregation
    # Mechanism: wait_poll (implemented via ExternalTaskSensor)
    # Note: external_dag_id and external_task_id are assumed based on the description
    wait_for_sales_aggregation = ExternalTaskSensor(
        task_id='wait_for_sales_aggregation',
        external_dag_id='daily_sales_aggregation',
        external_task_id=None,  # Waits for the entire DAG to complete
        allowed_states=['success'],
        failed_states=['failed', 'skipped'],
        timeout=3600,
        poke_interval=60,
        mode='poke'
    )

    # 2. load_sales_csv
    # Mechanism: python_callable
    load_sales_csv = PythonOperator(
        task_id='load_sales_csv',
        python_callable=load_sales_csv_callable,
    )

    # 3. generate_dashboard
    # Mechanism: python_callable
    generate_dashboard = PythonOperator(
        task_id='generate_dashboard',
        python_callable=generate_dashboard_callable,
    )

    # Explicit dependencies
    wait_for_sales_aggregation >> load_sales_csv >> generate_dashboard