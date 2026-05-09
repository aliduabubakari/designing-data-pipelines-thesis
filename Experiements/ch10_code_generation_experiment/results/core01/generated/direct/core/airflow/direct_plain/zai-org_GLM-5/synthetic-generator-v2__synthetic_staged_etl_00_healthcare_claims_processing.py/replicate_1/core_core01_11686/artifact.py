"""
Healthcare Claims Processing ETL Pipeline

Pipeline ID: synthetic-generator-v2__synthetic_staged_etl_00_healthcare_claims_processing.py
Purpose: Extract claims and provider data, join and transform them, then load analytics tables
         and refresh downstream BI reporting.
"""

from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator


# Default arguments for all tasks
default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'retries': 2,
    'retry_delay': timedelta(minutes=5),
}


def extract_claims(**context):
    """
    Extract patient claims from the claims CSV.
    Reads claims.csv and produces claims_data_extracted.
    """
    # Placeholder for claims extraction logic
    # In production, this would read from the configured file path
    claims_file = 'claims.csv'
    print(f"Extracting claims data from {claims_file}")
    # Process claims CSV and return extracted data reference
    return {'claims_data_extracted': 'extracted_claims_reference'}


def extract_providers(**context):
    """
    Extract provider data from the providers CSV.
    Reads providers.csv and produces providers_data_extracted.
    """
    # Placeholder for provider extraction logic
    # In production, this would read from the configured file path
    providers_file = 'providers.csv'
    print(f"Extracting provider data from {providers_file}")
    # Process providers CSV and return extracted data reference
    return {'providers_data_extracted': 'extracted_providers_reference'}


def transform_join(**context):
    """
    Join claims and providers, anonymize PII, and compute risk scores.
    Takes claims_data_extracted and providers_data_extracted as inputs.
    Produces transformed_data.
    """
    # Pull XCom data from upstream tasks
    ti = context['ti']
    claims_data = ti.xcom_pull(task_ids='extract_claims')
    providers_data = ti.xcom_pull(task_ids='extract_providers')
    
    print(f"Transforming and joining claims data: {claims_data}")
    print(f"Transforming and joining providers data: {providers_data}")
    print("Applying PII anonymization and computing risk scores")
    
    # Return transformed data reference
    return {'transformed_data': 'transformed_dataset_reference'}


def load_warehouse(**context):
    """
    Load transformed results into analytics warehouse tables.
    Loads to healthcare_analytics.claims_fact and healthcare_analytics.providers_dim.
    """
    # Pull transformed data from upstream task
    ti = context['ti']
    transformed_data = ti.xcom_pull(task_ids='transform_join')
    
    print(f"Loading transformed data to warehouse: {transformed_data}")
    print("Loading to healthcare_analytics.claims_fact")
    print("Loading to healthcare_analytics.providers_dim")
    
    return {'warehouse_load_status': 'completed'}


def refresh_bi(**context):
    """
    Trigger BI refresh after the transformation stage completes.
    Produces bi_refresh_initiated signal.
    """
    # Pull transformed data reference from upstream task
    ti = context['ti']
    transformed_data = ti.xcom_pull(task_ids='transform_join')
    
    print(f"Initiating BI refresh with data: {transformed_data}")
    print("Triggering downstream BI reporting refresh")
    
    return {'bi_refresh_initiated': True}


with DAG(
    dag_id='healthcare_claims_processing_etl',
    default_args=default_args,
    description='Extract claims and provider data, join and transform them, '
                'then load analytics tables and refresh downstream BI reporting.',
    schedule_interval='@daily',
    start_date=datetime(2024, 1, 1),
    catchup=False,
) as dag:

    # Task: Extract claims data from CSV
    extract_claims_task = PythonOperator(
        task_id='extract_claims',
        python_callable=extract_claims,
    )

    # Task: Extract provider data from CSV
    extract_providers_task = PythonOperator(
        task_id='extract_providers',
        python_callable=extract_providers,
    )

    # Task: Join and transform claims with providers
    transform_join_task = PythonOperator(
        task_id='transform_join',
        python_callable=transform_join,
    )

    # Task: Load transformed data to warehouse
    load_warehouse_task = PythonOperator(
        task_id='load_warehouse',
        python_callable=load_warehouse,
    )

    # Task: Refresh BI reporting
    refresh_bi_task = PythonOperator(
        task_id='refresh_bi',
        python_callable=refresh_bi,
    )

    # Define task dependencies
    # Parallel extraction of claims and providers
    # Both feed into transform_join
    # transform_join fans out to load_warehouse and refresh_bi
    [extract_claims_task, extract_providers_task] >> transform_join_task >> [load_warehouse_task, refresh_bi_task]