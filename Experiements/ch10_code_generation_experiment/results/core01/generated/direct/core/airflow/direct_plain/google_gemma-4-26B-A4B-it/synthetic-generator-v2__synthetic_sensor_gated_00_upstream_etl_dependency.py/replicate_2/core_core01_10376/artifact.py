from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.sensors.external_task import ExternalTaskSensor
from airflow.exceptions import AirflowException

# Default arguments based on pipeline description
DEFAULT_ARGS = {
    'owner': 'sales_team',
    'depends_on_past': False,
    'retries': 2,
    'retry_delay': timedelta(minutes=5),
}

def load_sales_csv_callable(**kwargs):
    """
    Objective: Load aggregated sales CSV data produced by the upstream workflow.
    Mechanism: python_callable
    """
    print("Starting load_sales_csv task...")
    # In a real scenario, this would involve reading from S3/GCS/Local and loading to a DB
    # For this implementation, we simulate the loading process.
    input_artifact = "aggregated_sales_csv"
    print(f"Reading data from {input_artifact}")
    
    # Simulate data processing
    validated_data = True 
    
    if not validated_data:
        raise AirflowException("Failed to validate sales data during load.")
    
    print("Successfully loaded and validated sales data.")
    return "validated_sales_data"

def generate_dashboard_callable(**kwargs):
    """
    Objective: Generate an executive dashboard from the validated sales data.
    Mechanism: python_callable
    """
    print("Starting generate_dashboard task...")
    # In a real scenario, this might trigger a BI tool API or run a notebook
    print("Generating executive_dashboard from validated_sales_data...")
    
    # Simulate dashboard generation
    dashboard_status = "success"
    
    if dashboard_status != "success":
        raise AirflowException("Dashboard generation failed.")
        
    print("Executive dashboard generated successfully.")
    return "executive_dashboard"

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
    # Note: ExternalTaskSensor assumes the upstream DAG/Task is in the same Airflow instance.
    # If it were a different system, a custom sensor or HttpSensor would be used.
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
    load_sales_csv = PythonOperator(
        task_id='load_sales_csv',
        python_callable=load_sales_csv_callable,
    )

    # 3. generate_dashboard
    generate_dashboard = PythonOperator(
        task_id='generate_dashboard',
        python_callable=generate_dashboard_callable,
    )

    # Explicit dependencies
    wait_for_sales_aggregation >> load_sales_csv >> generate_dashboard