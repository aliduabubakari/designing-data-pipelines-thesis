"""
Healthcare Claims Processing ETL Pipeline

Extract claims and provider data, join and transform them,
then load analytics tables and refresh downstream BI reporting.
"""

from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator


default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'start_date': datetime(2024, 1, 1),
    'retries': 2,
    'retry_delay': timedelta(minutes=5),
}


def extract_claims(**kwargs):
    """
    Extract patient claims from the claims CSV file.
    
    Reads claims.csv and produces claims_data_extracted.
    """
    import csv
    import os
    
    claims_file = '/data/input/claims.csv'
    extracted_data = []
    
    if os.path.exists(claims_file):
        with open(claims_file, 'r', newline='', encoding='utf-8') as f:
            reader = csv.DictReader(f)
            for row in reader:
                extracted_data.append(row)
    
    kwargs['ti'].xcom_push(key='claims_data_extracted', value=extracted_data)
    return f"Extracted {len(extracted_data)} claims records"


def extract_providers(**kwargs):
    """
    Extract provider data from the providers CSV file.
    
    Reads providers.csv and produces providers_data_extracted.
    """
    import csv
    import os
    
    providers_file = '/data/input/providers.csv'
    extracted_data = []
    
    if os.path.exists(providers_file):
        with open(providers_file, 'r', newline='', encoding='utf-8') as f:
            reader = csv.DictReader(f)
            for row in reader:
                extracted_data.append(row)
    
    kwargs['ti'].xcom_push(key='providers_data_extracted', value=extracted_data)
    return f"Extracted {len(extracted_data)} provider records"


def transform_join(**kwargs):
    """
    Join claims and providers, anonymize PII, and compute risk scores.
    
    Combines claims_data_extracted and providers_data_extracted,
    applies anonymization, and produces transformed_data.
    """
    ti = kwargs['ti']
    
    claims_data = ti.xcom_pull(task_ids='extract_claims', key='claims_data_extracted')
    providers_data = ti.xcom_pull(task_ids='extract_providers', key='providers_data_extracted')
    
    claims_data = claims_data or []
    providers_data = providers_data or []
    
    # Build provider lookup dictionary
    provider_lookup = {}
    for provider in providers_data:
        provider_id = provider.get('provider_id')
        if provider_id:
            provider_lookup[provider_id] = provider
    
    # Join and transform data
    transformed_data = []
    for claim in claims_data:
        provider_id = claim.get('provider_id')
        provider_info = provider_lookup.get(provider_id, {})
        
        # Anonymize PII fields (example fields)
        anonymized_record = {
            'claim_id': claim.get('claim_id'),
            'provider_id': provider_id,
            'provider_name': provider_info.get('provider_name', 'UNKNOWN'),
            'claim_date': claim.get('claim_date'),
            'claim_amount': claim.get('claim_amount'),
            'patient_hash': hash(claim.get('patient_id', '')),  # Anonymized patient ID
            'risk_score': _compute_risk_score(claim, provider_info),
        }
        transformed_data.append(anonymized_record)
    
    ti.xcom_push(key='transformed_data', value=transformed_data)
    return f"Transformed {len(transformed_data)} joined records"


def _compute_risk_score(claim, provider_info):
    """
    Compute a simple risk score based on claim and provider attributes.
    """
    score = 0.0
    
    amount = float(claim.get('claim_amount', 0) or 0)
    if amount > 10000:
        score += 0.3
    elif amount > 5000:
        score += 0.1
    
    provider_type = provider_info.get('provider_type', '')
    if provider_type in ['emergency', 'specialist']:
        score += 0.2
    
    return round(min(score, 1.0), 2)


def load_warehouse(**kwargs):
    """
    Load transformed results into analytics warehouse tables.
    
    Loads data into healthcare_analytics.claims_fact and
    healthcare_analytics.providers_dim tables.
    """
    ti = kwargs['ti']
    
    transformed_data = ti.xcom_pull(task_ids='transform_join', key='transformed_data')
    transformed_data = transformed_data or []
    
    # Simulate warehouse loading
    claims_fact_count = 0
    providers_dim_count = 0
    
    # Extract unique providers for dimension table
    unique_providers = set()
    for record in transformed_data:
        provider_id = record.get('provider_id')
        if provider_id:
            unique_providers.add((provider_id, record.get('provider_name', 'UNKNOWN')))
    
    # Load claims fact table
    for record in transformed_data:
        claims_fact_count += 1
    
    # Load providers dimension table
    for provider_id, provider_name in unique_providers:
        providers_dim_count += 1
    
    ti.xcom_push(key='claims_fact_loaded', value=claims_fact_count)
    ti.xcom_push(key='providers_dim_loaded', value=providers_dim_count)
    
    return f"Loaded {claims_fact_count} claims and {providers_dim_count} providers to warehouse"


def refresh_bi(**kwargs):
    """
    Trigger BI refresh after the transformation stage completes.
    
    Sends notification to BI tools to refresh dashboards and reports.
    """
    ti = kwargs['ti']
    
    transformed_data = ti.xcom_pull(task_ids='transform_join', key='transformed_data')
    transformed_data = transformed_data or []
    
    # Simulate BI refresh trigger
    bi_refresh_signal = {
        'status': 'initiated',
        'timestamp': datetime.utcnow().isoformat(),
        'record_count': len(transformed_data),
        'tables_refreshed': [
            'healthcare_analytics.claims_fact',
            'healthcare_analytics.providers_dim',
        ],
    }
    
    ti.xcom_push(key='bi_refresh_initiated', value=bi_refresh_signal)
    
    return f"BI refresh initiated for {len(transformed_data)} records"


with DAG(
    dag_id='healthcare_claims_processing_etl',
    default_args=default_args,
    schedule_interval='@daily',
    catchup=False,
    description='Extract claims and provider data, join and transform them, '
                'then load analytics tables and refresh downstream BI reporting.',
    tags=['healthcare', 'etl', 'claims', 'analytics'],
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
    
    # Define task dependencies
    # extract_claims and extract_providers run in parallel
    # both feed into transform_join
    # transform_join fans out to load_warehouse and refresh_bi
    [extract_claims_task, extract_providers_task] >> transform_join_task >> [load_warehouse_task, refresh_bi_task]