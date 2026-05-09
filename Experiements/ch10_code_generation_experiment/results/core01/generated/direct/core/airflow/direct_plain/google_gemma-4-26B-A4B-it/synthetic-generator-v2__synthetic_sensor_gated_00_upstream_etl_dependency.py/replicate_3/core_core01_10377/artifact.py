from datetime import datetime, timedelta
from airflow import DAG
from airflow.sensors.external_task import ExternalTaskSensor
from airflow.operators.python import PythonOperator
import logging

# Default arguments as per pipeline description
DEFAULT_ARGS = {
    'owner': 'sales_team',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 2,
    'retry_delay': timedelta(minutes=5),
}

def load_sales_csv_callable(**kwargs):
    """
    Objective: Load aggregated sales CSV data produced by the upstream workflow.
    Mechanism: python_callable
    """
    logging.info("Starting load_sales_csv process...")
    # In a real scenario, this would involve reading from S3/GCS/Local and loading to a DB
    # For this implementation, we simulate the loading of 'aggregated_sales_csv'
    input_artifact = "aggregated_sales_csv"
    output_artifact = "validated_sales_data"
    
    logging.info(f"Reading artifact: {input_artifact}")
    logging.info(f"Successfully loaded and transformed into: {output_artifact}")
    return output_artifact

def generate_dashboard_callable(**kwargs):
    """
    Objective: Generate an executive dashboard from the validated sales data.
    Mechanism: python_callable
    """
    logging.info("Starting generate_dashboard process...")
    # In a real scenario, this might trigger a BI tool API or run a visualization script
    # For this implementation, we simulate the generation of 'executive_dashboard'
    input_data = "validated_sales_data"
    output_report = "executive_dashboard"
    
    logging.info(f"Processing data from: {input_data}")
    logging.info(f"Dashboard generated successfully: {output_report}")
    return output_report

with DAG(
    dag_id='synthetic-generator-v2__synthetic_sensor_gated_00_upstream_etl_dependency',
    default_args=DEFAULT_ARGS,
    description='Wait for an upstream daily sales aggregation workflow, then load its output and generate an executive dashboard.',
    schedule_interval='@daily',
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=['sales', 'reporting'],
) as dag:

    # 1. wait_for_sales_aggregation
    # Mechanism: wait_poll (implemented via ExternalTaskSensor)
    # Objective: Wait for the upstream daily sales aggregation workflow to finish successfully.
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
    # Objective: Load aggregated sales CSV data produced by the upstream workflow.
    load_sales_csv = PythonOperator(
        task_id='load_sales_csv',
        python_callable=load_sales_csv_callable,
    )

    # 3. generate_dashboard
    # Mechanism: python_callable
    # Objective: Generate an executive dashboard from the validated sales data.
    generate_dashboard = PythonOperator(
        task_id='generate_dashboard',
        python_callable=generate_dashboard_callable,
    )

    # Explicit dependencies reflecting the linear flow
    wait_for_sales_aggregation >> load_sales_csv >> generate_dashboard