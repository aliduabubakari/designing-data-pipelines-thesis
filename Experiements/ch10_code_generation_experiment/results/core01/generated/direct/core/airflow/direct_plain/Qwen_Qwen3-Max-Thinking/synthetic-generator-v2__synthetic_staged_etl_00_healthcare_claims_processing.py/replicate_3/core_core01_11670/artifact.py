from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator

# Define default_args as per pipeline description
default_args = {
    'owner': 'data-engineering',
    'retries': 2,
    'retry_delay': timedelta(minutes=5),
    'start_date': datetime(2024, 1, 1),
}

# Define the DAG
dag = DAG(
    dag_id='healthcare_claims_processing_etl',
    schedule_interval='@daily',
    catchup=False,
    default_args=default_args,
    description='Healthcare Claims Processing ETL Pipeline',
    tags=['healthcare', 'etl', 'staged_etl'],
)


def extract_claims_callable():
    # Simulate reading claims.csv and producing claims_data_extracted
    # In real use, this would read from a file system or object store
    import pandas as pd
    df = pd.read_csv('claims.csv')
    # Store in XCom or intermediate storage; for demo, just return shape
    return df.shape


def extract_providers_callable():
    # Simulate reading providers.csv and producing providers_data_extracted
    import pandas as pd
    df = pd.read_csv('providers.csv')
    return df.shape


def transform_join_callable(**context):
    # Simulate joining and transforming data
    # In practice, pull from XCom or shared storage
    ti = context['ti']
    claims_shape = ti.xcom_pull(task_ids='extract_claims')
    providers_shape = ti.xcom_pull(task_ids='extract_providers')
    # Perform join, anonymization, risk scoring
    # Return transformed data info
    return {'claims_rows': claims_shape[0], 'providers_rows': providers_shape[0]}


def load_warehouse_callable(**context):
    # Simulate loading into warehouse tables
    ti = context['ti']
    data_info = ti.xcom_pull(task_ids='transform_join')
    # Load into healthcare_analytics.claims_fact and providers_dim
    return f"Loaded {data_info['claims_rows']} claims and {data_info['providers_rows']} providers"


def refresh_bi_callable(**context):
    # Simulate triggering BI refresh
    ti = context['ti']
    data_info = ti.xcom_pull(task_ids='transform_join')
    # Trigger BI tool refresh (e.g., via API)
    return f"BI refresh initiated for {data_info['claims_rows']} claims"


# Define tasks
extract_claims = PythonOperator(
    task_id='extract_claims',
    python_callable=extract_claims_callable,
    dag=dag,
)

extract_providers = PythonOperator(
    task_id='extract_providers',
    python_callable=extract_providers_callable,
    dag=dag,
)

transform_join = PythonOperator(
    task_id='transform_join',
    python_callable=transform_join_callable,
    dag=dag,
)

load_warehouse = PythonOperator(
    task_id='load_warehouse',
    python_callable=load_warehouse_callable,
    dag=dag,
)

refresh_bi = PythonOperator(
    task_id='refresh_bi',
    python_callable=refresh_bi_callable,
    dag=dag,
)

# Set dependencies
[extract_claims, extract_providers] >> transform_join
transform_join >> [load_warehouse, refresh_bi]