from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.models import Variable
from airflow.hooks.postgres import PostgresHook
import logging
import csv
import os

# Default arguments for the DAG
default_args = {
    'retries': 2,
    'retry_delay': timedelta(minutes=5),
    'start_date': datetime(2024, 1, 1),
}

# Configuration via Airflow Variables (with safe defaults)
CLAIMS_CSV_PATH = Variable.get("claims_csv_path", default_var="/opt/airflow/data/claims.csv")
PROVIDERS_CSV_PATH = Variable.get("providers_csv_path", default_var="/opt/airflow/data/providers.csv")
WAREHOUSE_CONN_ID = Variable.get("warehouse_conn_id", default_var="analytics_warehouse")

def extract_claims(**context):
    """
    Extract patient claims from the claims CSV file.
    Returns list of claim records as dictionaries.
    """
    logging.info(f"Extracting claims from {CLAIMS_CSV_PATH}")
    claims = []
    try:
        with open(CLAIMS_CSV_PATH, 'r', newline='', encoding='utf-8') as f:
            reader = csv.DictReader(f)
            for row in reader:
                claims.append(row)
        logging.info(f"Extracted {len(claims)} claim records")
        return claims
    except FileNotFoundError:
        logging.error(f"Claims file not found: {CLAIMS_CSV_PATH}")
        raise
    except Exception as e:
        logging.error(f"Error extracting claims: {str(e)}")
        raise

def extract_providers(**context):
    """
    Extract provider data from the providers CSV file.
    Returns list of provider records as dictionaries.
    """
    logging.info(f"Extracting providers from {PROVIDERS_CSV_PATH}")
    providers = []
    try:
        with open(PROVIDERS_CSV_PATH, 'r', newline='', encoding='utf-8') as f:
            reader = csv.DictReader(f)
            for row in reader:
                providers.append(row)
        logging.info(f"Extracted {len(providers)} provider records")
        return providers
    except FileNotFoundError:
        logging.error(f"Providers file not found: {PROVIDERS_CSV_PATH}")
        raise
    except Exception as e:
        logging.error(f"Error extracting providers: {str(e)}")
        raise

def transform_join(**context):
    """
    Join claims and providers, anonymize PII, and compute risk scores.
    Returns dictionary with 'claims' and 'providers' transformed datasets.
    """
    ti = context['ti']
    claims = ti.xcom_pull(task_ids='extract_claims')
    providers = ti.xcom_pull(task_ids='extract_providers')
    
    if not claims or not providers:
        raise ValueError("Missing input data from extraction tasks")
    
    logging.info(f"Transforming {len(claims)} claims with {len(providers)} providers")
    
    # Build provider lookup dictionary
    provider_dict = {p.get('provider_id') or p.get('id'): p for p in providers}
    
    # PII fields to remove (adjust based on actual CSV headers)
    claims_pii_fields = ['patient_name', 'patient_ssn', 'patient_address', 'patient_dob']
    providers_pii_fields = ['provider_name', 'provider_ssn', 'provider_address', 'provider_npi']
    
    transformed_claims = []
    for claim in claims:
        # Remove PII from claim
        clean_claim = {k: v for k, v in claim.items() if k not in claims_pii_fields}
        
        # Join with provider data
        provider_id = claim.get('provider_id') or claim.get('providerid')
        if provider_id and provider_id in provider_dict:
            provider = provider_dict[provider_id]
            # Remove PII from provider
            clean_provider = {k: v for k, v in provider.items() if k not in providers_pii_fields}
            # Add selected provider fields to claim (denormalization for fact table)
            clean_claim['provider_specialty'] = clean_provider.get('specialty') or clean_provider.get('provider_specialty')
            clean_claim['provider_state'] = clean_provider.get('state') or clean_provider.get('provider_state')
        
        # Compute risk score (placeholder logic - adjust based on business rules)
        clean_claim['risk_score'] = compute_risk_score(clean_claim)
        transformed_claims.append(clean_claim)
    
    # Transform providers for dimension table
    transformed_providers = []
    for provider in providers:
        clean_provider = {k: v for k, v in provider.items() if k not in providers_pii_fields}
        transformed_providers.append(clean_provider)
    
    result = {
        'claims': transformed_claims,
        'providers': transformed_providers
    }
    logging.info(f"Transformation complete: {len(transformed_claims)} claims, {len(transformed_providers)} providers")
    return result

def compute_risk_score(claim):
    """
    Placeholder risk score calculation.
    Implement actual business logic based on claim attributes.
    """
    # Example: simple risk score based on claim amount (adjust as needed)
    try:
        amount = float(claim.get('claim_amount', 0) or claim.get('amount', 0))
        return min(amount / 1000, 10)  # Cap at 10
    except (ValueError, TypeError):
        return 0.0

def load_warehouse(**context):
    """
    Load transformed results into analytics warehouse tables.
    Uses PostgresHook to insert into claims_fact and providers_dim.
    """
    ti = context['ti']
    transformed_data = ti.xcom_pull(task_ids='transform_join')
    
    if not transformed_data:
        raise ValueError("Missing transformed data")
    
    claims = transformed_data.get('claims', [])
    providers = transformed_data.get('providers', [])
    
    if not claims or not providers:
        raise ValueError("Empty transformed datasets")
    
    logging.info(f"Loading {len(claims)} claims and {len(providers)} providers to warehouse")
    
    hook = PostgresHook(postgres_conn_id=WAREHOUSE_CONN_ID)
    
    try:
        # Load claims fact table
        if claims:
            hook.insert_rows(
                table='healthcare_analytics.claims_fact',
                rows=claims,
                commit_every=1000
            )
            logging.info(f"Loaded {len(claims)} rows into claims_fact")
        
        # Load providers dimension table
        if providers:
            hook.insert_rows(
                table='healthcare_analytics.providers_dim',
                rows=providers,
                commit_every=1000
            )
            logging.info(f"Loaded {len(providers)} rows into providers_dim")
            
    except Exception as e:
        logging.error(f"Warehouse load failed: {str(e)}")
        raise

def refresh_bi(**context):
    """
    Trigger BI refresh after transformation stage completes.
    Placeholder implementation - integrate with actual BI tool API.
    """
    ti = context['ti']
    transformed_data = ti.xcom_pull(task_ids='transform_join')
    
    if not transformed_data:
        raise ValueError("Missing transformed data for BI refresh")
    
    logging.info("Initiating BI refresh")
    
    # Placeholder: Implement actual BI tool integration
    # Example: call BI tool's refresh API, or trigger downstream Airflow DAG
    # For now, just log and return signal
    
    refresh_signal = "bi_refresh_initiated"
    logging.info(f"BI refresh triggered: {refresh_signal}")
    return refresh_signal

with DAG(
    'healthcare_claims_processing_etl',
    schedule_interval='@daily',
    catchup=False,
    default_args=default_args,
    tags=['healthcare', 'etl', 'staged_etl'],
    doc_md="""
    ## Healthcare Claims Processing ETL Pipeline
    Extracts claims and provider data from CSV files, joins and transforms them,
    then loads analytics warehouse tables and triggers BI refresh.
    """
) as dag:
    
    # Extract tasks (parallel entry points)
    extract_claims_task = PythonOperator(
        task_id='extract_claims',
        python_callable=extract_claims,
        provide_context=True,
    )
    
    extract_providers_task = PythonOperator(
        task_id='extract_providers',
        python_callable=extract_providers,
        provide_context=True,
    )
    
    # Transform task (depends on both extracts)
    transform_join_task = PythonOperator(
        task_id='transform_join',
        python_callable=transform_join,
        provide_context=True,
    )
    
    # Load warehouse task
    load_warehouse_task = PythonOperator(
        task_id='load_warehouse',
        python_callable=load_warehouse,
        provide_context=True,
    )
    
    # BI refresh task
    refresh_bi_task = PythonOperator(
        task_id='refresh_bi',
        python_callable=refresh_bi,
        provide_context=True,
    )
    
    # Define dependencies
    [extract_claims_task, extract_providers_task] >> transform_join_task
    transform_join_task >> [load_warehouse_task, refresh_bi_task]