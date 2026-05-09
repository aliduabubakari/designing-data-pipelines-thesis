import logging
from datetime import datetime, timedelta
import os
import json
import pandas as pd

from airflow import DAG
from airflow.operators.python import PythonOperator

# Configure logging
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

# Default arguments for DAG
default_args = {
    'retries': 2,
    'retry_delay': timedelta(minutes=5),
    'owner': 'airflow',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
}

# File paths (configurable via environment variables)
CLAIMS_CSV_PATH = os.getenv('CLAIMS_CSV_PATH', '/opt/airflow/data/claims.csv')
PROVIDERS_CSV_PATH = os.getenv('PROVIDERS_CSV_PATH', '/opt/airflow/data/providers.csv')

def extract_claims(**context):
    """
    Extract patient claims from the claims CSV file.
    Returns data as XCom for downstream processing.
    """
    logger.info(f"Extracting claims from {CLAIMS_CSV_PATH}")
    
    try:
        # Read CSV file
        df = pd.read_csv(CLAIMS_CSV_PATH)
        
        # Basic validation
        if df.empty:
            raise ValueError("Claims CSV file is empty")
        
        # Convert to dictionary for XCom serialization
        claims_data = df.to_dict(orient='records')
        
        # Push to XCom
        context['ti'].xcom_push(key='claims_data', value=claims_data)
        logger.info(f"Successfully extracted {len(claims_data)} claim records")
        
    except FileNotFoundError:
        logger.error(f"Claims CSV file not found at {CLAIMS_CSV_PATH}")
        raise
    except Exception as e:
        logger.error(f"Error extracting claims: {str(e)}")
        raise

def extract_providers(**context):
    """
    Extract provider data from the providers CSV file.
    Returns data as XCom for downstream processing.
    """
    logger.info(f"Extracting providers from {PROVIDERS_CSV_PATH}")
    
    try:
        # Read CSV file
        df = pd.read_csv(PROVIDERS_CSV_PATH)
        
        # Basic validation
        if df.empty:
            raise ValueError("Providers CSV file is empty")
        
        # Convert to dictionary for XCom serialization
        providers_data = df.to_dict(orient='records')
        
        # Push to XCom
        context['ti'].xcom_push(key='providers_data', value=providers_data)
        logger.info(f"Successfully extracted {len(providers_data)} provider records")
        
    except FileNotFoundError:
        logger.error(f"Providers CSV file not found at {PROVIDERS_CSV_PATH}")
        raise
    except Exception as e:
        logger.error(f"Error extracting providers: {str(e)}")
        raise

def transform_join(**context):
    """
    Join claims and providers data, anonymize PII, and compute risk scores.
    Returns transformed data as XCom for downstream loading.
    """
    logger.info("Starting transformation and join process")
    
    try:
        ti = context['ti']
        
        # Pull data from XCom
        claims_data = ti.xcom_pull(task_ids='extract_claims', key='claims_data')
        providers_data = ti.xcom_pull(task_ids='extract_providers', key='providers_data')
        
        if not claims_data or not providers_data:
            raise ValueError("Missing input data from extraction tasks")
        
        # Convert to DataFrames
        claims_df = pd.DataFrame(claims_data)
        providers_df = pd.DataFrame(providers_data)
        
        logger.info(f"Claims shape: {claims_df.shape}, Providers shape: {providers_df.shape}")
        
        # Join data on provider_id (assuming common key)
        if 'provider_id' not in claims_df.columns or 'provider_id' not in providers_df.columns:
            raise ValueError("Missing 'provider_id' column for join operation")
        
        joined_df = pd.merge(
            claims_df, 
            providers_df, 
            on='provider_id', 
            how='inner',
            suffixes=('_claim', '_provider')
        )
        
        logger.info(f"Joined data shape: {joined_df.shape}")
        
        # Anonymize PII columns (example: drop or hash columns with sensitive info)
        pii_patterns = ['name', 'ssn', 'address', 'phone', 'email', 'birth', 'dob']
        pii_columns = []
        
        for col in joined_df.columns:
            col_lower = col.lower()
            if any(pattern in col_lower for pattern in pii_patterns):
                pii_columns.append(col)
        
        if pii_columns:
            logger.info(f"Anonymizing PII columns: {pii_columns}")
            # For PII columns, we'll drop them (in production, consider hashing or tokenization)
            joined_df = joined_df.drop(columns=pii_columns)
        
        # Compute risk scores (example formula based on claim amount and patient age)
        risk_score_columns = []
        
        if 'claim_amount' in joined_df.columns and 'patient_age' in joined_df.columns:
            # Simple risk score: normalized claim amount * age factor
            joined_df['risk_score'] = (
                (joined_df['claim_amount'] - joined_df['claim_amount'].min()) / 
                (joined_df['claim_amount'].max() - joined_df['claim_amount'].min() + 1e-10)
            ) * (joined_df['patient_age'] / 100.0)
            risk_score_columns.append('risk_score')
            logger.info("Computed risk scores using claim amount and patient age")
        else:
            # Default risk score if required columns missing
            joined_df['risk_score'] = 0.0
            risk_score_columns.append('risk_score')
            logger.warning("Using default risk score (required columns missing)")
        
        # Add metadata columns
        joined_df['etl_timestamp'] = datetime.utcnow().isoformat()
        joined_df['etl_batch_id'] = f"batch_{datetime.utcnow().strftime('%Y%m%d_%H%M%S')}"
        
        # Convert to dictionary for XCom
        transformed_data = joined_df.to_dict(orient='records')
        
        # Push to XCom
        ti.xcom_push(key='transformed_data', value=transformed_data)
        logger.info(f"Transformation complete. Final shape: {joined_df.shape}")
        logger.info(f"Columns: {list(joined_df.columns)}")
        
    except Exception as e:
        logger.error(f"Error in transformation: {str(e)}")
        raise

def load_warehouse(**context):
    """
    Load transformed results into analytics warehouse tables.
    Simulates loading into claims_fact and providers_dim tables.
    """
    logger.info("Starting warehouse load process")
    
    try:
        ti = context['ti']
        transformed_data = ti.xcom_pull(task_ids='transform_join', key='transformed_data')
        
        if not transformed_data:
            raise ValueError("No transformed data available for loading")
        
        df = pd.DataFrame(transformed_data)
        logger.info(f"Loading {len(df)} records into analytics warehouse")
        
        # In production, this would use database connections (e.g., PostgresHook, SnowflakeHook)
        # For this simulation, we'll log the intended operations
        
        # Simulate loading claims_fact table
        claims_fact_columns = [col for col in df.columns if col.startswith('claim_') or col in ['risk_score', 'etl_timestamp', 'etl_batch_id']]
        claims_fact_df = df[claims_fact_columns].copy()
        logger.info(f"Simulating load to healthcare_analytics.claims_fact with {len(claims_fact_df)} records")
        logger.info(f"Claims fact columns: {list(claims_fact_df.columns)}")
        
        # Simulate loading providers_dim table
        providers_dim_columns = [col for col in df.columns if col.startswith('provider_') or col in ['etl_timestamp', 'etl_batch_id']]
        providers_dim_df = df[providers_dim_columns].drop_duplicates(subset=['provider_id'], keep='first')
        logger.info(f"Simulating load to healthcare_analytics.providers_dim with {len(providers_dim_df)} records")
        logger.info(f"Providers dim columns: {list(providers_dim_df.columns)}")
        
        # In production, you would use:
        #   from airflow.providers.postgres.hooks.postgres import PostgresHook
        #   hook = PostgresHook(postgres_conn_id='analytics_warehouse')
        #   records = claims_fact_df.to_dict(orient='records')
        #   hook.insert_rows(table='healthcare_analytics.claims_fact', rows=records)
        
        logger.info("Warehouse load simulation complete")
        
    except Exception as e:
        logger.error(f"Error loading warehouse: {str(e)}")
        raise

def refresh_bi(**context):
    """
    Trigger BI refresh after transformation stage completes.
    Simulates triggering BI tool refresh.
    """
    logger.info("Initiating BI refresh")
    
    try:
        ti = context['ti']
        transformed_data = ti.xcom_pull(task_ids='transform_join', key='transformed_data')
        
        if not transformed_data:
            logger.warning("No transformed data available, but proceeding with BI refresh")
        
        # In production, this might:
        #   - Call BI tool API (e.g., Tableau Server, Power BI REST API)
        #   - Trigger dbt Cloud job
        #   - Send notification to BI team
        #   - Update metadata table
        
        # Simulate BI refresh trigger
        refresh_id = f"bi_refresh_{datetime.utcnow().strftime('%Y%m%d_%H%M%S')}"
        
        # Push signal to XCom
        ti.xcom_push(key='bi_refresh_initiated', value={
            'refresh_id': refresh_id,
            'timestamp': datetime.utcnow().isoformat(),
            'status': 'triggered'
        })
        
        logger.info(f"BI refresh triggered successfully. Refresh ID: {refresh_id}")
        logger.info("Note: In production, this would integrate with your BI tool's API")
        
    except Exception as e:
        logger.error(f"Error triggering BI refresh: {str(e)}")
        raise

# Define DAG
with DAG(
    dag_id='healthcare_claims_processing_etl',
    description='Healthcare Claims Processing ETL Pipeline - Extract, transform, and load claims data',
    schedule_interval='@daily',
    start_date=datetime(2024, 1, 1),
    catchup=False,
    default_args=default_args,
    tags=['healthcare', 'etl', 'staged_etl', 'claims'],
    doc_md="""
    ## Healthcare Claims Processing ETL Pipeline
    
    **Purpose**: Extract claims and provider data, join and transform them, then load analytics tables and refresh downstream BI reporting.
    
    **Topology**: Staged ETL with parallel extraction, sequential transformation, and parallel downstream loading.
    
    **Schedule**: Daily at midnight UTC
    
    **Steps**:
    1. extract_claims - Read claims CSV
    2. extract_providers - Read providers CSV  
    3. transform_join - Join data, anonymize PII, compute risk scores
    4. load_warehouse - Load to analytics warehouse tables
    5. refresh_bi - Trigger BI refresh
    
    **External Systems**:
    - Filesystem: CSV input files
    - Database: Analytics warehouse
    - Cloud Service: BI tools
    """
) as dag:
    
    # Define tasks
    extract_claims_task = PythonOperator(
        task_id='extract_claims',
        python_callable=extract_claims,
        doc_md="Extract patient claims from claims CSV file"
    )
    
    extract_providers_task = PythonOperator(
        task_id='extract_providers',
        python_callable=extract_providers,
        doc_md="Extract provider data from providers CSV file"
    )
    
    transform_join_task = PythonOperator(
        task_id='transform_join',
        python_callable=transform_join,
        doc_md="Join claims and providers, anonymize PII, compute risk scores"
    )
    
    load_warehouse_task = PythonOperator(
        task_id='load_warehouse',
        python_callable=load_warehouse,
        doc_md="Load transformed results into analytics warehouse tables"
    )
    
    refresh_bi_task = PythonOperator(
        task_id='refresh_bi',
        python_callable=refresh_bi,
        doc_md="Trigger BI refresh after transformation completes"
    )
    
    # Define dependencies
    # Parallel extraction -> transformation
    [extract_claims_task, extract_providers_task] >> transform_join_task
    
    # Transformation -> parallel downstream tasks
    transform_join_task >> [load_warehouse_task, refresh_bi_task]