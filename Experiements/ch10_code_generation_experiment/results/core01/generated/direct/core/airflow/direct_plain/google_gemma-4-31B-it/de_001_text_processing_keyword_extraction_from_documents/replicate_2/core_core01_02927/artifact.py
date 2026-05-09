import os
import pandas as pd
import numpy as np
from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator

# Constants for file paths
BASE_DIR = "/tmp/airflow_processing"
RAW_DOCS = os.path.join(BASE_DIR, "raw_documents.parquet")
CLEANED_DOCS = os.path.join(BASE_DIR, "cleaned_documents.parquet")
PROCESSED_DOCS = os.path.join(BASE_DIR, "processed_documents.parquet")
FINAL_OUTPUT = os.path.join(BASE_DIR, "final_output_report.csv")

def ensure_dir():
    if not os.path.exists(BASE_DIR):
        os.makedirs(BASE_DIR)

def generate_documents(**kwargs):
    ensure_dir()
    # Generate synthetic document data
    data = {
        'doc_id': range(1, 11),
        'text': [f"This is synthetic document {i} containing keywords like Airflow and Data" for i in range(1, 11)],
        'timestamp': [datetime.now()] * 10
    }
    df = pd.DataFrame(data)
    df.to_parquet(RAW_DOCS)
    print(f"Generated raw documents at {RAW_DOCS}")

def explore_data(**kwargs):
    df = pd.read_parquet(RAW_DOCS)
    stats = df.describe(include='all')
    print("Exploration Statistics:\n", stats)
    print(f"Total documents processed: {len(df)}")

def clean_data(**kwargs):
    df = pd.read_parquet(RAW_DOCS)
    # Standardize text: lowercase and strip
    df['text'] = df['text'].str.lower().str.strip()
    df.to_parquet(CLEANED_DOCS)
    print(f"Cleaned documents saved to {CLEANED_DOCS}")

def extract_features(**kwargs):
    df = pd.read_parquet(CLEANED_DOCS)
    # Simple keyword extraction: count occurrences of 'airflow' and 'data'
    df['keyword_airflow_count'] = df['text'].str.count('airflow')
    df['keyword_data_count'] = df['text'].str.count('data')
    df['text_length'] = df['text'].str.len()
    df.to_parquet(PROCESSED_DOCS)
    print(f"Processed features saved to {PROCESSED_DOCS}")

def validate_data(**kwargs):
    df = pd.read_parquet(PROCESSED_DOCS)
    # Business rule: text_length must be > 0 and counts must be non-negative
    is_valid = (df['text_length'] > 0).all() and (df['keyword_airflow_count'] >= 0).all()
    
    # Push validation result to XCom for the next task
    kwargs['ti'].xcom_push(key='validation_results', value={'is_valid': is_valid})
    print(f"Validation results: {is_valid}")
    return is_valid

def save_and_report(**kwargs):
    ti = kwargs['ti']
    validation_results = ti.xcom_pull(key='validation_results', task_ids='validate_data')
    
    if not validation_results or not validation_results.get('is_valid'):
        print("Warning: Data validation failed. Proceeding with caution.")
    
    df = pd.read_parquet(PROCESSED_DOCS)
    df.to_csv(FINAL_OUTPUT, index=False)
    print(f"Final report exported to {FINAL_OUTPUT}")

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'start_date': datetime(2023, 1, 1),
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

with DAG(
    dag_id='de_001_text_processing_keyword_extraction_from_documents',
    default_args=default_args,
    description='Keyword Extraction Pipeline',
    schedule_interval=None,
    catchup=False,
    tags=['text_processing', 'batch'],
) as dag:

    t1 = PythonOperator(
        task_id='generate_documents',
        python_callable=generate_documents,
    )

    t2 = PythonOperator(
        task_id='explore_data',
        python_callable=explore_data,
    )

    t3 = PythonOperator(
        task_id='clean_data',
        python_callable=clean_data,
    )

    t4 = PythonOperator(
        task_id='extract_features',
        python_callable=extract_features,
    )

    t5 = PythonOperator(
        task_id='validate_data',
        python_callable=validate_data,
    )

    t6 = PythonOperator(
        task_id='save_and_report',
        python_callable=save_and_report,
    )

    # Topology: fan_out_fan_in
    # generate_documents -> explore_data
    # generate_documents -> clean_data -> extract_features -> validate_data -> save_and_report
    #                                              \-> save_and_report
    t1 >> [t2, t3]
    t3 >> t4
    t4 >> [t5, t6]
    t5 >> t6