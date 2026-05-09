from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.sensors.external_task import ExternalTaskSensor

def load_sales_csv_logic(**kwargs):
    """
    Objective: Load aggregated sales CSV data produced by the upstream workflow.
    Mechanism: python_callable
    """
    print("Loading aggregated_sales_csv...")
    # Logic to load CSV and validate data would go here
    # For simulation, we push a dummy value to XCom
    kwargs['ti'].xcom_push(key='validated_sales_data', value='path/to/validated_sales_data.parquet')
    print("Successfully loaded and validated sales data.")

def generate_dashboard_logic(**kwargs):
    """
    Objective: Generate an executive dashboard from the validated sales data.
    Mechanism: python_callable
    """
    ti = kwargs['ti']
    validated_data = ti.xcom_pull(task_ids='load_sales_csv', key='validated_sales_data')
    print(f"Generating executive dashboard using data from: {validated_data}")
    # Logic to generate dashboard artifact would go here
    print("Executive dashboard generated successfully.")

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'start_date': datetime(2024, 1, 1),
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 2,
    'retry_delay': timedelta(minutes=5),
}

with DAG(
    dag_id='synthetic-generator-v2__synthetic_sensor_gated_00_upstream_etl_dependency',
    name='executive_sales_dashboard',
    default_args=default_args,
    description='Wait for an upstream daily sales aggregation workflow, then load its output and generate an executive dashboard',
    schedule_interval='@daily',
    catchup=False,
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

    # Step 2: Load aggregated sales CSV data produced by the upstream workflow.
    # Mechanism: python_callable
    load_sales_csv = PythonOperator(
        task_id='load_sales_csv',
        python_callable=load_sales_csv_logic,
        provide_context=True,
    )

    # Step 3: Generate an executive dashboard from the validated sales data.
    # Mechanism: python_callable
    generate_dashboard = PythonOperator(
        task_id='generate_dashboard',
        python_callable=generate_dashboard_logic,
        provide_context=True,
    )

    # Define dependencies
    wait_for_sales_aggregation >> load_sales_csv >> generate_dashboard