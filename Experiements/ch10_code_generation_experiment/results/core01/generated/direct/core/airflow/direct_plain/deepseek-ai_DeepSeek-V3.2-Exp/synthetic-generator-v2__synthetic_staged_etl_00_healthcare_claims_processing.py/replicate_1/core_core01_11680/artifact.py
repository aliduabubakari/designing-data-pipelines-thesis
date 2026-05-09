from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.sensors.filesystem import FileSensor
from airflow.utils.task_group import TaskGroup
import pandas as pd
import logging

# Default arguments for the DAG
default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'start_date': datetime(2024, 1, 1),
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 2,
    'retry_delay': timedelta(minutes=5),
}

# Define the DAG
with DAG(
    dag_id='healthcare_claims_processing_etl',
    default_args=default_args,
    description='Healthcare Claims Processing ETL Pipeline',
    schedule_interval='@daily',
    catchup=False,
    tags=['healthcare', 'etl', 'claims'],
) as dag:

    # File sensors to wait for input files
    wait_for_claims_file = FileSensor(
        task_id='wait_for_claims_file',
        filepath='claims.csv',
        poke_interval=30,
        timeout=300,
        mode='poke',
    )

    wait_for_providers_file = FileSensor(
        task_id='wait_for_providers_file',
        filepath='providers.csv',
        poke_interval=30,
        timeout=300,
        mode='poke',
    )

    # Task 1: Extract claims data
    def extract_claims(**kwargs):
        """
        Extract patient claims from the claims CSV.
        """
        try:
            df = pd.read_csv('claims.csv')
            logging.info(f"Successfully extracted {len(df)} claims records")
            # In a real scenario, you might store this in XCom or process further
            kwargs['ti'].xcom_push(key='claims_data_extracted', value=df.to_json())
            return 'claims_data_extracted'
        except Exception as e:
            logging.error(f"Failed to extract claims data: {e}")
            raise

    extract_claims_task = PythonOperator(
        task_id='extract_claims',
        python_callable=extract_claims,
        retries=2,
        retry_delay=timedelta(minutes=5),
    )

    # Task 2: Extract providers data
    def extract_providers(**kwargs):
        """
        Extract provider data from the providers CSV.
        """
        try:
            df = pd.read_csv('providers.csv')
            logging.info(f"Successfully extracted {len(df)} provider records")
            kwargs['ti'].xcom_push(key='providers_data_extracted', value=df.to_json())
            return 'providers_data_extracted'
        except Exception as e:
            logging.error(f"Failed to extract providers data: {e}")
            raise

    extract_providers_task = PythonOperator(
        task_id='extract_providers',
        python_callable=extract_providers,
        retries=2,
        retry_delay=timedelta(minutes=5),
    )

    # Task 3: Transform and join data
    def transform_join(**kwargs):
        """
        Join claims and providers, anonymize PII, and compute risk scores.
        """
        try:
            ti = kwargs['ti']
            claims_json = ti.xcom_pull(task_ids='extract_claims', key='claims_data_extracted')
            providers_json = ti.xcom_pull(task_ids='extract_providers', key='providers_data_extracted')
            
            claims_df = pd.read_json(claims_json)
            providers_df = pd.read_json(providers_json)
            
            # Join data on provider_id (assuming this column exists)
            # In a real scenario, you would verify column names and join logic
            merged_df = pd.merge(claims_df, providers_df, on='provider_id', how='left')
            
            # Anonymize PII (example: mask patient names)
            if 'patient_name' in merged_df.columns:
                merged_df['patient_name'] = 'ANONYMIZED'
            
            # Compute risk scores (example placeholder logic)
            if 'claim_amount' in merged_df.columns:
                merged_df['risk_score'] = merged_df['claim_amount'] * 0.01
            
            logging.info(f"Transformed dataset has {len(merged_df)} records")
            ti.xcom_push(key='transformed_data', value=merged_df.to_json())
            return 'transformed_data'
        except Exception as e:
            logging.error(f"Failed to transform and join data: {e}")
            raise

    transform_join_task = PythonOperator(
        task_id='transform_join',
        python_callable=transform_join,
        retries=2,
        retry_delay=timedelta(minutes=5),
    )

    # Task 4: Load data to warehouse
    def load_warehouse(**kwargs):
        """
        Load transformed results into analytics warehouse tables.
        """
        try:
            ti = kwargs['ti']
            transformed_json = ti.xcom_pull(task_ids='transform_join', key='transformed_data')
            transformed_df = pd.read_json(transformed_json)
            
            # In a real scenario, you would:
            # 1. Connect to the analytics warehouse
            # 2. Load data into healthcare_analytics.claims_fact
            # 3. Load data into healthcare_analytics.providers_dim
            
            logging.info(f"Loading {len(transformed_df)} records to warehouse")
            logging.info("Simulating load to healthcare_analytics.claims_fact")
            logging.info("Simulating load to healthcare_analytics.providers_dim")
            
            # Placeholder for actual database operations
            # Example: 
            # from sqlalchemy import create_engine
            # engine = create_engine('warehouse_connection_string')
            # transformed_df.to_sql('claims_fact', engine, schema='healthcare_analytics', if_exists='append')
            
            return 'warehouse_loaded'
        except Exception as e:
            logging.error(f"Failed to load data to warehouse: {e}")
            raise

    load_warehouse_task = PythonOperator(
        task_id='load_warehouse',
        python_callable=load_warehouse,
        retries=2,
        retry_delay=timedelta(minutes=5),
    )

    # Task 5: Refresh BI
    def refresh_bi(**kwargs):
        """
        Trigger BI refresh after the transformation stage completes.
        """
        try:
            ti = kwargs['ti']
            transformed_json = ti.xcom_pull(task_ids='transform_join', key='transformed_data')
            transformed_df = pd.read_json(transformed_json)
            
            # In a real scenario, you would:
            # 1. Make an API call to trigger BI refresh
            # 2. Or update a flag in a database
            # 3. Or send a notification
            
            logging.info(f"Triggering BI refresh for {len(transformed_df)} records")
            logging.info("BI refresh initiated")
            
            ti.xcom_push(key='bi_refresh_initiated', value=True)
            return 'bi_refresh_initiated'
        except Exception as e:
            logging.error(f"Failed to refresh BI: {e}")
            raise

    refresh_bi_task = PythonOperator(
        task_id='refresh_bi',
        python_callable=refresh_bi,
        retries=2,
        retry_delay=timedelta(minutes=5),
    )

    # Set up dependencies
    wait_for_claims_file >> extract_claims_task
    wait_for_providers_file >> extract_providers_task
    
    extract_claims_task >> transform_join_task
    extract_providers_task >> transform_join_task
    
    transform_join_task >> load_warehouse_task
    transform_join_task >> refresh_bi_task