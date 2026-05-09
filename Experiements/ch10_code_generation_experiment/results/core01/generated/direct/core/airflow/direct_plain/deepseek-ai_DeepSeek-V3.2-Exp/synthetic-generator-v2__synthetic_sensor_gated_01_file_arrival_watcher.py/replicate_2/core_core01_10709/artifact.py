import os
from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.sensors.filesystem import FileSensor
from airflow.providers.postgres.operators.postgres import PostgresOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook
import pandas as pd
import logging

logger = logging.getLogger(__name__)

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 2,
    'retry_delay': timedelta(minutes=5),
}

def validate_schema_function(**context):
    """
    Validate the schema of the incoming transaction file.
    """
    ds_nodash = context['ds_nodash']
    file_path = f"/data/incoming/transactions_{ds_nodash}.csv"
    
    logger.info(f"Validating schema for file: {file_path}")
    
    try:
        df = pd.read_csv(file_path)
        
        expected_columns = [
            'transaction_id',
            'customer_id',
            'transaction_date',
            'amount',
            'currency',
            'merchant',
            'category'
        ]
        
        actual_columns = list(df.columns)
        
        if set(expected_columns) != set(actual_columns):
            missing = set(expected_columns) - set(actual_columns)
            extra = set(actual_columns) - set(expected_columns)
            error_msg = f"Schema validation failed. Missing columns: {missing}. Extra columns: {extra}"
            logger.error(error_msg)
            raise ValueError(error_msg)
        
        for col in expected_columns:
            if col not in df.columns:
                error_msg = f"Required column '{col}' not found in file"
                logger.error(error_msg)
                raise ValueError(error_msg)
        
        logger.info(f"Schema validation passed for {file_path}")
        logger.info(f"File shape: {df.shape}")
        logger.info(f"Columns: {list(df.columns)}")
        
        return "schema_validation_passed"
        
    except Exception as e:
        logger.error(f"Schema validation failed: {str(e)}")
        raise

def load_db_function(**context):
    """
    Load validated transaction data into PostgreSQL.
    """
    ds_nodash = context['ds_nodash']
    file_path = f"/data/incoming/transactions_{ds_nodash}.csv"
    
    logger.info(f"Loading data from {file_path} into PostgreSQL")
    
    try:
        df = pd.read_csv(file_path)
        
        postgres_hook = PostgresHook(postgres_conn_id='postgres_default')
        engine = postgres_hook.get_sqlalchemy_engine()
        
        df.to_sql(
            'transactions',
            engine,
            schema='public',
            if_exists='append',
            index=False,
            method='multi'
        )
        
        row_count = len(df)
        logger.info(f"Successfully loaded {row_count} rows into public.transactions")
        
        return f"loaded_{row_count}_rows"
        
    except Exception as e:
        logger.error(f"Failed to load data into PostgreSQL: {str(e)}")
        raise

with DAG(
    dag_id='file_arrival_watcher',
    default_args=default_args,
    description='Wait for dated transaction file, validate schema, and load into PostgreSQL',
    schedule_interval='@daily',
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=['synthetic', 'file_watcher', 'postgres'],
) as dag:
    
    wait_for_file = FileSensor(
        task_id='wait_for_file',
        filepath="/data/incoming/transactions_{{ ds_nodash }}.csv",
        poke_interval=30,
        timeout=86400,
        mode='poke',
        retries=2,
        retry_delay=timedelta(minutes=5),
    )
    
    validate_schema = PythonOperator(
        task_id='validate_schema',
        python_callable=validate_schema_function,
        retries=2,
        retry_delay=timedelta(minutes=5),
    )
    
    load_db = PythonOperator(
        task_id='load_db',
        python_callable=load_db_function,
        retries=2,
        retry_delay=timedelta(minutes=5),
    )
    
    wait_for_file >> validate_schema >> load_db