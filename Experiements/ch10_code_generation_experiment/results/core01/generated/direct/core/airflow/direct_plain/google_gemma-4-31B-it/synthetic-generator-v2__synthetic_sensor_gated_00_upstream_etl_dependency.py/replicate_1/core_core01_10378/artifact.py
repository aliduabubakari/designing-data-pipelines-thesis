from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.sensors.external_task import ExternalTaskSensor
import logging

# Default arguments for the DAG
default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'start_date': datetime(2024, 1, 1),
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 2,
    'retry_delay': timedelta(minutes=5),
}

def load_sales_csv_logic(**kwargs):
    """
    Objective: Load aggregated sales CSV data produced by the upstream workflow.
    Mechanism: python_callable
    """
    logging.info("Loading aggregated_sales_csv...")
    # Simulation of loading CSV and validating data
    validated_sales_data = {"status": "success", "rows": 1000, "data": "simulated_dataframe"}
    logging.info(f"Successfully loaded and validated sales data: {validated_sales_data}")
    return validated_sales_data

def generate_dashboard_logic(**kwargs):
    """
    Objective: Generate an executive dashboard from the validated sales data.
    Mechanism: python_callable
    """
    ti = kwargs['ti']
    # Pull data from the previous task
    sales_data = ti.xcom_pull(task_ids='load_sales_csv')
    
    if not sales_data:
        raise ValueError("No validated sales data found in XCom")
        
    logging.info(f"Generating executive dashboard using data: {sales_data}")
    # Simulation of dashboard generation
    dashboard_artifact = "executive_dashboard_v1.pdf"
    logging.info(f"Dashboard generated successfully: {dashboard_artifact}")
    return dashboard_artifact

with DAG(
    dag_id='synthetic-generator-v2__synthetic_sensor_gated_00_upstream_etl_dependency',
    name='executive_sales_dashboard',
    schedule_interval='@daily',
    catchup=False,
    default_args=default_args,
    tags=['sales', 'batch', 'sensor_gated'],
) as dag:

    # Step 1: Wait for the upstream daily sales aggregation workflow to finish successfully.
    # Mechanism: wait_poll (Implemented via ExternalTaskSensor)
    wait_for_sales_aggregation = ExternalTaskSensor(
        task_id='wait_for_sales_aggregation',
        external_dag_id='daily_sales_aggregation',
        external_task_id=None,  # Wait for the entire DAG to complete
        allowed_states=['success'],
        failed_states=['failed', 'skipped'],
        timeout=3600,
        poke_interval=60,
        mode='poke',
    )

    # Step 2: Load aggregated sales CSV data.
    load_sales_csv = PythonOperator(
        task_id='load_sales_csv',
        python_callable=load_sales_csv_logic,
    )

    # Step 3: Generate an executive dashboard.
    generate_dashboard = PythonOperator(
        task_id='generate_dashboard',
        python_callable=generate_dashboard_logic,
    )

    # Define the linear dependency flow
    wait_for_sales_aggregation >> load_sales_csv >> generate_dashboard