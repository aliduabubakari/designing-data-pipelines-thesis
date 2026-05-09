from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.sensors.external_task import ExternalTaskSensor
from datetime import datetime, timedelta
import pandas as pd

default_args = {
    'owner': 'airflow',
    'retries': 2,
    'retry_delay': timedelta(minutes=5),
    'start_date': datetime(2024, 1, 1)
}

def load_sales_csv():
    # Placeholder for loading and validating sales CSV data
    # In practice, this would read from the aggregated_sales_csv location
    # and perform validation/transformation
    sales_data = pd.read_csv('/path/to/aggregated_sales_csv')
    validated_data = sales_data.dropna()
    validated_data.to_csv('/path/to/validated_sales_data', index=False)
    print("Sales CSV loaded and validated successfully")

def generate_dashboard():
    # Placeholder for generating executive dashboard
    # In practice, this would read validated data and create dashboard
    validated_data = pd.read_csv('/path/to/validated_sales_data')
    dashboard_data = validated_data.groupby('category')['sales'].sum()
    dashboard_data.to_csv('/path/to/executive_dashboard')
    print("Executive dashboard generated successfully")

with DAG(
    dag_id='executive_sales_dashboard',
    default_args=default_args,
    description='Wait for upstream sales aggregation, then generate executive dashboard',
    schedule_interval='@daily',
    catchup=False,
    tags=['sales', 'dashboard']
) as dag:

    wait_for_sales_aggregation = ExternalTaskSensor(
        task_id='wait_for_sales_aggregation',
        external_dag_id='daily_sales_aggregation',
        external_task_id=None,  # Wait for entire DAG completion
        allowed_states=['success'],
        failed_states=['failed', 'skipped'],
        timeout=3600,
        poke_interval=60,
        mode='poke'
    )

    load_sales_csv = PythonOperator(
        task_id='load_sales_csv',
        python_callable=load_sales_csv,
        retries=2,
        retry_delay=timedelta(minutes=5)
    )

    generate_dashboard = PythonOperator(
        task_id='generate_dashboard',
        python_callable=generate_dashboard,
        retries=2,
        retry_delay=timedelta(minutes=5)
    )

    wait_for_sales_aggregation >> load_sales_csv >> generate_dashboard