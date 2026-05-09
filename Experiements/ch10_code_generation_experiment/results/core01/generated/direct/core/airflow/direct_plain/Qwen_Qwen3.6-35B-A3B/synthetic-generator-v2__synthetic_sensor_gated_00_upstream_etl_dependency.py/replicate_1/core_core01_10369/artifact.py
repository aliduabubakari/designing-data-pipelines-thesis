from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.sensors.external_task import ExternalTaskSensor

def load_sales_csv_callable(**context):
    """Load aggregated sales CSV data produced by the upstream workflow."""
    # Simulate loading aggregated_sales_csv and producing validated_sales_data
    validated_sales_data = {"source": "aggregated_sales_csv", "status": "validated"}
    context['task_instance'].xcom_push(key='validated_sales_data', value=validated_sales_data)
    return validated_sales_data

def generate_dashboard_callable(**context):
    """Generate an executive dashboard from the validated sales data."""
    ti = context['task_instance']
    validated_sales_data = ti.xcom_pull(task_ids='load_sales_csv', key='validated_sales_data')
    # Simulate dashboard generation
    executive_dashboard = {"source": "validated_sales_data", "status": "generated"}
    return executive_dashboard

default_args = {
    'owner': 'airflow',
    'retries': 2,
    'retry_delay': timedelta(minutes=5),
}

with DAG(
    dag_id='executive_sales_dashboard',
    schedule_interval='@daily',
    start_date=datetime(2024, 1, 1),
    catchup=False,
    default_args=default_args,
    tags=['sales', 'dashboard'],
) as dag:

    wait_for_sales_aggregation = ExternalTaskSensor(
        task_id='wait_for_sales_aggregation',
        external_dag_id='daily_sales_aggregation',
        external_task_id='execute',  # Placeholder: replace with actual upstream task ID
        allowed_states=['success'],
        failed_states=['failed', 'skipped'],
        timeout=3600,
        poke_interval=60,
    )

    load_sales_csv = PythonOperator(
        task_id='load_sales_csv',
        python_callable=load_sales_csv_callable,
    )

    generate_dashboard = PythonOperator(
        task_id='generate_dashboard',
        python_callable=generate_dashboard_callable,
    )

    wait_for_sales_aggregation >> load_sales_csv >> generate_dashboard