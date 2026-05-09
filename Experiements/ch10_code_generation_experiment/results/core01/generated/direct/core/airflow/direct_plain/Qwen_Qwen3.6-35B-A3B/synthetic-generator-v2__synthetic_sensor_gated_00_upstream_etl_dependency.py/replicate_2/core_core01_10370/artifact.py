from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.sensors.external import ExternalDagSensor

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

    def load_sales_csv_callable(**context):
        # Loads aggregated_sales_csv and returns validated_sales_data
        # Placeholder for actual file loading and validation logic
        print("Loading aggregated sales CSV...")
        validated_data = {"status": "validated", "records": 0}
        context['ti'].xcom_push(key='validated_sales_data', value=validated_data)
        return validated_data

    def generate_dashboard_callable(**context):
        # Generates executive_dashboard from validated_sales_data
        ti = context['ti']
        validated_data = ti.xcom_pull(task_ids='load_sales_csv', key='validated_sales_data')
        print(f"Generating dashboard from validated data...")
        dashboard_artifact = {"status": "generated", "type": "executive"}
        ti.xcom_push(key='executive_dashboard', value=dashboard_artifact)
        return dashboard_artifact

    wait_for_sales_aggregation = ExternalDagSensor(
        task_id='wait_for_sales_aggregation',
        external_dag_id='daily_sales_aggregation',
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