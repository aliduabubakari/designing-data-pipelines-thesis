from datetime import datetime, timedelta
import os
import pandas as pd
from airflow import DAG
from airflow.operators.python import PythonOperator

# Constants
BASE_DIR = "/tmp/airflow_processing"
RAW_DOCS_PATH = os.path.join(BASE_DIR, "raw_documents.parquet")
CLEANED_DOCS_PATH = os.path.join(BASE_DIR, "cleaned_documents.parquet")
PROCESSED_DOCS_PATH = os.path.join(BASE_DIR, "processed_documents.parquet")
FINAL_REPORT_PATH = os.path.join(BASE_DIR, "final_output_report.csv")

def ensure_dir():
    if not os.path.exists(BASE_DIR):
        os.makedirs(BASE_DIR)

def generate_documents_func():
    ensure_dir()
    # Simulating synthetic document generation
    df = pd.DataFrame({
        'doc_id': [1, 2, 3],
        'text': ['Hello world', 'Airflow is great', 'Keyword extraction is useful'],
        'timestamp': [datetime.now()] * 3
    })
    df.to_parquet(RAW_DOCS_PATH)
    print(f"Generated raw documents at {RAW_DOCS_PATH}")

def explore_data_func():
    if not os.path.exists(RAW_DOCS_PATH):
        raise FileNotFoundError(f"Missing input file: {RAW_DOCS_PATH}")
    df = pd.read_parquet(RAW_DOCS_PATH)
    print(f"Exploration Stats - Rows: {len(df)}, Columns: {list(df.columns)}")
    print(f"Sample Text: {df['text'].iloc[0]}")

def clean_data_func():
    if not os.path.exists(RAW_DOCS_PATH):
        raise FileNotFoundError(f"Missing input file: {RAW_DOCS_PATH}")
    df = pd.read_parquet(RAW_DOCS_PATH)
    # Simulating cleaning: lowercase and strip
    df['text'] = df['text'].str.lower().str.strip()
    df.to_parquet(CLEANED_DOCS_PATH)
    print(f"Cleaned data saved to {CLEANED_DOCS_PATH}")

def extract_features_func():
    if not os.path.exists(CLEANED_DOCS_PATH):
        raise FileNotFoundError(f"Missing input file: {CLEANED_DOCS_PATH}")
    df = pd.read_parquet(CLEANED_DOCS_PATH)
    # Simulating feature extraction: word count
    df['word_count'] = df['text'].apply(lambda x: len(x.split()))
    df.to_parquet(PROCESSED_DOCS_PATH)
    print(f"Features extracted and saved to {PROCESSED_DOCS_PATH}")

def validate_data_func():
    if not os.path.exists(PROCESSED_DOCS_PATH):
        raise FileNotFoundError(f"Missing input file: {PROCESSED_DOCS_PATH}")
    df = pd.read_parquet(PROCESSED_DOCS_PATH)
    # Simulating validation logic
    validation_results = {
        "is_valid": True,
        "row_count": len(df),
        "missing_values": df.isnull().sum().sum()
    }
    print(f"Validation Results: {validation_results}")
    return validation_results

def save_and_report_func(**context):
    # Pull validation results from the validate_data task via XCom
    validation_results = context['ti'].xcom_pull(task_ids='validate_data')
    
    if not os.path.exists(PROCESSED_DOCS_PATH):
        raise FileNotFoundError(f"Missing input file: {PROCESSED_DOCS_PATH}")
    
    df = pd.read_parquet(PROCESSED_DOCS_PATH)
    
    # Add validation metadata to the report
    df['validation_status'] = 'passed' if validation_results.get('is_valid') else 'failed'
    
    df.to_csv(FINAL_REPORT_PATH, index=False)
    print(f"Final report generated at {FINAL_REPORT_PATH}")
    print(f"Validation summary used: {validation_results}")

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'start_date': datetime(2023, 1, 1),
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

with DAG(
    dag_id='keyword_extraction_pipeline',
    default_args=default_args,
    description='Generate synthetic documents, clean, extract keywords, and report',
    schedule_interval=None,
    catchup=False,
    tags=['text_processing', 'de_001'],
) as dag:

    generate_documents = PythonOperator(
        task_id='generate_documents',
        python_callable=generate_documents_func,
    )

    explore_data = PythonOperator(
        task_id='explore_data',
        python_callable=explore_data_func,
    )

    clean_data = PythonOperator(
        task_id='clean_data',
        python_callable=clean_data_func,
    )

    extract_features = PythonOperator(
        task_id='extract_features',
        python_callable=extract_features_func,
    )

    validate_data = PythonOperator(
        task_id='validate_data',
        python_callable=validate_data_func,
    )

    save_and_report = PythonOperator(
        task_id='save_and_report',
        python_callable=save_and_report_func,
    )

    # Define Dependencies
    # Topology: fan_out_fan_in
    # generate_documents -> explore_data (branch 1)
    # generate_documents -> clean_data (branch 2)
    # clean_data -> extract_features -> validate_data -> save_and_report
    # extract_features -> save_and_report (parallel path)
    
    generate_documents >> [explore_data, clean_data]
    clean_data >> extract_features
    extract_features >> [validate_data, save_and_report]
    validate_data >> save_and_report