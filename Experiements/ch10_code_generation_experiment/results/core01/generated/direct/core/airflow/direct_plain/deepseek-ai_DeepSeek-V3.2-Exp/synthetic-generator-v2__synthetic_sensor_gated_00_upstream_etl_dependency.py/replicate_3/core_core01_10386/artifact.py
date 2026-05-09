import pendulum
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.sensors.external_task import ExternalTaskSensor

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'start_date': pendulum.datetime(2024, 1, 1, tz="UTC"),
    'retries': 2,
    'retry_delay': pendulum.duration(minutes=5),
}

def load_sales_csv_func(**context):
    """
    Load aggregated sales CSV data produced by the upstream workflow.
    Placeholder for actual CSV loading and validation logic.
    """
    # In a real implementation, read the CSV file, validate, and return data.
    # For example: pandas.read_csv('/path/to/aggregated_sales.csv')
    print("Loading and validating sales CSV data.")
    validated_data = "validated_sales_data"
    return validated_data

def generate_dashboard_func(**context):
    """
    Generate an executive dashboard from the validated sales data.
    Placeholder for actual dashboard generation logic.
    """
    # Pull validated data from XCom if needed
    ti = context['ti']
    validated_data = ti.xcom_pull(task_ids='load_sales_csv')
    print(f"Generating executive dashboard using {validated_data}.")
    dashboard = "executive_dashboard"
    return dashboard

with DAG(
    dag_id='synthetic-generator-v2__synthetic_sensor_gated_00_upstream_etl_dependency',
    default_args=default_args,
    description='Wait for upstream daily sales aggregation, then load its output and generate an executive dashboard.',
    schedule_interval='@daily',
    catchup=False,
    tags=['sales', 'dashboard', 'sensor_gated'],
) as dag:

    wait_for_sales_aggregation = ExternalTaskSensor(
        task_id='wait_for_sales_aggregation',
        external_dag_id='daily_sales_aggregation',  # Assumed external DAG ID
        external_task_id=None,  # Wait for the whole DAG to complete
        allowed_states=['success'],
        failed_states=['failed', 'skipped'],
        mode='poke',
        poke_interval=60,
        timeout=3600,
        retries=2,
        retry_delay=pendulum.duration(minutes=5),
    )

    load_sales_csv = PythonOperator(
        task_id='load_sales_csv',
        python_callable=load_sales_csv_func,
        retries=2,
        retry_delay=pendulum.duration(minutes=5),
    )

    generate_dashboard = PythonOperator(
        task_id='generate_dashboard',
        python_callable=generate_dashboard_func,
        retries=2,
        retry_delay=pendulum.duration(minutes=5),
    )

    wait_for_sales_aggregation >> load_sales_csv >> generate_dashboard