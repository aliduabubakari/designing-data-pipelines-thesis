from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
import logging

# Default arguments as per pipeline description
default_args = {
    'owner': 'healthcare_data_eng',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 2,
    'retry_delay': timedelta(minutes=5),
}

def extract_claims_func(**kwargs):
    """Extract patient claims from the claims CSV."""
    logging.info("Reading claims.csv...")
    # Logic to read claims.csv and produce claims_data_extracted
    logging.info("Successfully extracted claims_data_extracted")
    return "claims_data_extracted"

def extract_providers_func(**kwargs):
    """Extract provider data from the providers CSV."""
    logging.info("Reading providers.csv...")
    # Logic to read providers.csv and produce providers_data_extracted
    logging.info("Successfully extracted providers_data_extracted")
    return "providers_data_extracted"

def transform_join_func(**kwargs):
    """Join claims and providers, anonymize PII, and compute risk scores."""
    ti = kwargs['ti']
    claims_data = ti.xcom_pull(task_ids='extract_claims')
    providers_data = ti.xcom_pull(task_ids='extract_providers')
    
    logging.info(f"Joining {claims_data} and {providers_data}")
    logging.info("Anonymizing PII and computing risk scores...")
    # Logic for transformation
    logging.info("Successfully created transformed_data")
    return "transformed_data"

def load_warehouse_func(**kwargs):
    """Load transformed results into analytics warehouse tables."""
    ti = kwargs['ti']
    transformed_data = ti.xcom_pull(task_ids='transform_join')
    
    logging.info(f"Loading {transformed_data} into healthcare_analytics.claims_fact and healthcare_analytics.providers_dim")
    # Logic to execute SQL/Load data into warehouse
    logging.info("Warehouse load complete.")

def refresh_bi_func(**kwargs):
    """Trigger BI refresh after the transformation stage completes."""
    ti = kwargs['ti']
    transformed_data = ti.xcom_pull(task_ids='transform_join')
    
    logging.info(f"Triggering BI refresh signal using {transformed_data}")
    # Logic to call BI tool API or trigger signal
    logging.info("bi_refresh_initiated")

with DAG(
    dag_id='healthcare_claims_processing_etl',
    default_args=default_args,
    description='Extract claims and provider data, join and transform them, then load analytics tables and refresh downstream BI reporting.',
    schedule_interval='@daily',
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=['healthcare', 'staged_etl'],
) as dag:

    extract_claims = PythonOperator(
        task_id='extract_claims',
        python_callable=extract_claims_func,
    )

    extract_providers = PythonOperator(
        task_id='extract_providers',
        python_callable=extract_providers_func,
    )

    transform_join = PythonOperator(
        task_id='transform_join',
        python_callable=transform_join_func,
    )

    load_warehouse = PythonOperator(
        task_id='load_warehouse',
        python_callable=load_warehouse_func,
    )

    refresh_bi = PythonOperator(
        task_id='refresh_bi',
        python_callable=refresh_bi_func,
    )

    # Define dependencies
    # extract_claims -> transform_join
    # extract_providers -> transform_join
    # transform_join -> load_warehouse
    # transform_join -> refresh_bi
    
    [extract_claims, extract_providers] >> transform_join
    transform_join >> [load_warehouse, refresh_bi]