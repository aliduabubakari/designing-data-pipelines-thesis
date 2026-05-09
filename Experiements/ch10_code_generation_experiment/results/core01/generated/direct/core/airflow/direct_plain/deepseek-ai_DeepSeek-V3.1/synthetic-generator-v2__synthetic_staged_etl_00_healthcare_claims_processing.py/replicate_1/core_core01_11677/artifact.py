import json
import pandas as pd
from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.dummy import DummyOperator
from airflow.utils.dates import days_ago

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'start_date': days_ago(1),
    'retries': 2,
    'retry_delay': timedelta(minutes=5),
    'email_on_failure': False,
    'email_on_retry': False,
}

def extract_claims_func(**kwargs):
    # Simulate reading claims CSV
    claims_df = pd.read_csv('/path/to/claims.csv')
    # In a real scenario, you might process and store the data
    # For demonstration, we'll push to XCom
    kwargs['ti'].xcom_push(key='claims_data_extracted', value=claims_df.to_json())

def extract_providers_func(**kwargs):
    # Simulate reading providers CSV
    providers_df = pd.read_csv('/path/to/providers.csv')
    kwargs['ti'].xcom_push(key='providers_data_extracted', value=providers_df.to_json())

def transform_join_func(**kwargs):
    ti = kwargs['ti']
    claims_json = ti.xcom_pull(task_ids='extract_claims', key='claims_data_extracted')
    providers_json = ti.xcom_pull(task_ids='extract_providers', key='providers_data_extracted')
    
    claims_df = pd.read_json(claims_json)
    providers_df = pd.read_json(providers_json)
    
    # Perform join operation (example: on provider_id)
    merged_df = pd.merge(claims_df, providers_df, on='provider_id', how='left')
    
    # Simulate PII anonymization and risk scoring
    if 'patient_name' in merged_df.columns:
        merged_df['patient_name'] = 'ANONYMIZED'
    merged_df['risk_score'] = merged_df['claim_amount'] * 0.1  # Example calculation
    
    kwargs['ti'].xcom_push(key='transformed_data', value=merged_df.to_json())

def load_warehouse_func(**kwargs):
    ti = kwargs['ti']
    transformed_json = ti.xcom_pull(task_ids='transform_join', key='transformed_data')
    transformed_df = pd.read_json(transformed_json)
    
    # Simulate loading to warehouse tables
    # In reality, you would use SQLAlchemy, pandas.to_sql, or similar
    print(f"Loading {len(transformed_df)} records to healthcare_analytics.claims_fact and healthcare_analytics.providers_dim")

def refresh_bi_func(**kwargs):
    ti = kwargs['ti']
    transformed_json = ti.xcom_pull(task_ids='transform_join', key='transformed_data')
    # Simulate triggering BI refresh
    print("BI refresh initiated with transformed data")

with DAG(
    'healthcare_claims_processing_etl',
    default_args=default_args,
    description='Healthcare Claims Processing ETL Pipeline',
    schedule_interval='@daily',
    catchup=False,
    tags=['healthcare', 'etl'],
) as dag:

    start = DummyOperator(task_id='start')

    extract_claims = PythonOperator(
        task_id='extract_claims',
        python_callable=extract_claims_func,
        retries=2,
        retry_delay=timedelta(minutes=5),
    )

    extract_providers = PythonOperator(
        task_id='extract_providers',
        python_callable=extract_providers_func,
        retries=2,
        retry_delay=timedelta(minutes=5),
    )

    transform_join = PythonOperator(
        task_id='transform_join',
        python_callable=transform_join_func,
        retries=2,
        retry_delay=timedelta(minutes=5),
    )

    load_warehouse = PythonOperator(
        task_id='load_warehouse',
        python_callable=load_warehouse_func,
        retries=2,
        retry_delay=timedelta(minutes=5),
    )

    refresh_bi = PythonOperator(
        task_id='refresh_bi',
        python_callable=refresh_bi_func,
        retries=2,
        retry_delay=timedelta(minutes=5),
    )

    end = DummyOperator(task_id='end')

    start >> [extract_claims, extract_providers] >> transform_join >> [load_warehouse, refresh_bi] >> end