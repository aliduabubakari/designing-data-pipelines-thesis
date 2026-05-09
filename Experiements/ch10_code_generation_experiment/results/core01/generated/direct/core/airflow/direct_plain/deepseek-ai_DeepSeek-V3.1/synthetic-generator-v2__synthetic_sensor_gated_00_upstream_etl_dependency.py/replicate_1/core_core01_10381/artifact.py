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
    # Placeholder for loading aggregated sales CSV data
    # Implementation would read from aggregated_sales_csv and validate
    pass

def generate_dashboard():
    # Placeholder for generating executive dashboard
    # Implementation would use validated_sales_data to create dashboard
    pass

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
        retries=2,
        retry_delay='PT5M'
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