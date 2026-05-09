"""
Healthcare Claims Processing ETL Pipeline

Pipeline ID: synthetic-generator-v2__synthetic_staged_etl_00_healthcare_claims_processing.py
Purpose: Extract claims and provider data, join and transform them, then load analytics tables
         and refresh downstream BI reporting.
"""

from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.python import PythonOperator


default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'retries': 2,
    'retry_delay': timedelta(minutes=5),
}


def extract_claims(**context):
    """Extract patient claims from the claims CSV."""
    claims_file = '/data/claims.csv'
    print(f"Extracting claims from {claims_file}")
    claims_data = {'status': 'extracted', 'source': claims_file}
    context['ti'].xcom_push(key='claims_data_extracted', value=claims_data)
    return claims_data


def extract_providers(**context):
    """Extract provider data from the providers CSV."""
    providers_file = '/data/providers.csv'
    print(f"Extracting providers from {providers_file}")
    providers_data = {'status': 'extracted', 'source': providers_file}
    context['ti'].xcom_push(key='providers_data_extracted', value=providers_data)
    return providers_data


def transform_join(**context):
    """Join claims and providers, anonymize PII, and compute risk scores."""
    ti = context['ti']
    claims_data = ti.xcom_pull(task_ids='extract_claims', key='claims_data_extracted')
    providers_data = ti.xcom_pull(task_ids='extract_providers', key='providers_data_extracted')

    print("Joining claims and providers data")
    print("Anonymizing PII fields")
    print("Computing risk scores")

    transformed_data = {
        'status': 'transformed',
        'claims_source': claims_data.get('source') if claims_data else None,
        'providers_source': providers_data.get('source') if providers_data else None,
    }
    ti.xcom_push(key='transformed_data', value=transformed_data)
    return transformed_data


def load_warehouse(**context):
    """Load transformed results into analytics warehouse tables."""
    ti = context['ti']
    transformed_data = ti.xcom_pull(task_ids='transform_join', key='transformed_data')

    print("Loading data to healthcare_analytics.claims_fact")
    print("Loading data to healthcare_analytics.providers_dim")

    result = {
        'status': 'loaded',
        'tables': ['healthcare_analytics.claims_fact', 'healthcare_analytics.providers_dim'],
        'source_data': transformed_data,
    }
    return result


def refresh_bi(**context):
    """Trigger BI refresh after the transformation stage completes."""
    ti = context['ti']
    transformed_data = ti.xcom_pull(task_ids='transform_join', key='transformed_data')

    print("Initiating BI refresh for downstream reporting")

    bi_refresh_signal = {
        'status': 'initiated',
        'source_data': transformed_data,
    }
    ti.xcom_push(key='bi_refresh_initiated', value=bi_refresh_signal)
    return bi_refresh_signal


with DAG(
    dag_id='healthcare_claims_processing_etl',
    default_args=default_args,
    description='Extract claims and provider data, join and transform them, then load analytics tables and refresh downstream BI reporting.',
    schedule_interval='@daily',
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=['healthcare', 'etl', 'staged'],
) as dag:

    extract_claims_task = PythonOperator(
        task_id='extract_claims',
        python_callable=extract_claims,
    )

    extract_providers_task = PythonOperator(
        task_id='extract_providers',
        python_callable=extract_providers,
    )

    transform_join_task = PythonOperator(
        task_id='transform_join',
        python_callable=transform_join,
    )

    load_warehouse_task = PythonOperator(
        task_id='load_warehouse',
        python_callable=load_warehouse,
    )

    refresh_bi_task = PythonOperator(
        task_id='refresh_bi',
        python_callable=refresh_bi,
    )

    # Dependencies: parallel extraction -> join/transform -> parallel load and BI refresh
    [extract_claims_task, extract_providers_task] >> transform_join_task >> [load_warehouse_task, refresh_bi_task]