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
    # Generate synthetic data
    data = {
        'doc_id': range(100),
        'text': [f"This is synthetic document {i} containing keywords like Airflow and Data" for i in range(100)],
        'timestamp': [datetime.now()] * 100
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
    # Simple cleaning: lowercase and strip
    df['text'] = df['text'].str.lower().str.strip()
    df.to_parquet(CLEANED_DOCS)
    print(f"Cleaned documents saved to {CLEANED_DOCS}")

def extract_features(**kwargs):
    df = pd.read_parquet(CLEANED_DOCS)
    # Simple feature extraction: word count and keyword presence
    df['word_count'] = df['text'].apply(lambda x: len(x.split()))
    df['has_airflow'] = df['text'].apply(lambda x: 'airflow' in x)
    df.to_parquet(PROCESSED_DOCS)
    print(f"Processed features saved to {PROCESSED_DOCS}")

def validate_data(**kwargs):
    df = pd.read_parquet(PROCESSED_DOCS)
    # Business rule: word_count must be > 0
    invalid_count = len(df[df['word_count'] <= 0])
    
    # Push validation results to XCom for the next task
    validation_results = {
        "status": "SUCCESS" if invalid_count == 0 else "FAILED",
        "invalid_records": invalid_count,
        "total_records": len(df)
    }
    print(f"Validation Results: {validation_results}")
    return validation_results

def save_and_report(**kwargs):
    ti = kwargs['ti']
    validation_results = ti.xcom_pull(task_ids='validate_data')
    df = pd.read_parquet(PROCESSED_DOCS)
    
    # Append validation summary to the report or log it
    df.to_csv(FINAL_OUTPUT, index=False)
    
    with open(f"{FINAL_OUTPUT}.log", "w") as f:
        f.write(f"Report generated at {datetime.now()}\n")
        f.write(f"Validation Summary: {validation_results}\n")
    
    print(f"Final report and logs saved to {FINAL_OUTPUT}")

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
    name='keyword_extraction_pipeline',
    default_args=default_args,
    description='Generate synthetic documents, clean, extract keywords, and report',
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
    # generate_documents -> clean_data
    # clean_data -> extract_features
    # extract_features -> validate_data
    # extract_features -> save_and_report
    # validate_data -> save_and_report
    
    t1 >> [t2, t3]
    t3 >> t4
    t4 >> [t5, t6]
    t5 >> t6