from datetime import datetime
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.sensors.external_task import ExternalTaskSensor

default_args = {
    'owner': 'airflow',
    'start_date': datetime(2024, 1, 1),
    'retries': 2,
    'retry_delay': 'PT5M'
}

def load_sales_csv():
    # Placeholder implementation for loading CSV data
    print("Loading aggregated sales CSV data")
    # Add actual CSV loading logic here

def generate_dashboard():
    # Placeholder implementation for generating dashboard
    print("Generating executive dashboard")
    # Add actual dashboard generation logic here

with DAG(
    dag_id='executive_sales_dashboard',
    default_args=default_args,
    schedule_interval='@daily',
    catchup=False,
    tags=['sales']
) as dag:

    wait_for_sales_aggregation = ExternalTaskSensor(
        task_id='wait_for_sales_aggregation',
        external_dag_id='daily_sales_aggregation',
        allowed_states=['success'],
        failed_states=['failed', 'skipped'],
        timeout=3600,
        poke_interval=60,
        mode='reschedule'
    )

    load_sales_csv = PythonOperator(
        task_id='load_sales_csv',
        python_callable=load_sales_csv,
        retries=2,
        retry_delay='PT5M'
    )

    generate_dashboard = PythonOperator(
        task_id='generate_dashboard',
        python_callable=generate_dashboard,
        retries=2,
        retry_delay='PT5M'
    )

    wait_for_sales_aggregation >> load_sales_csv >> generate_dashboard