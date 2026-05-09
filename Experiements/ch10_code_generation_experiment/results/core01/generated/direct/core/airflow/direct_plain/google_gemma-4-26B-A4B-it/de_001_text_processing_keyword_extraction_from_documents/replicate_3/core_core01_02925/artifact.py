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

# Ensure directory exists
os.makedirs(BASE_DIR, exist_ok=True)

def generate_documents_func():
    """Generate synthetic document data."""
    data = {
        "doc_id": [1, 2, 3],
        "text": ["Artificial Intelligence is fascinating.", "Airflow is an orchestrator.", "Data engineering is key."],
        "timestamp": [datetime.now()] * 3
    }
    df = pd.DataFrame(data)
    df.to_parquet(RAW_DOCS_PATH)
    print(f"Generated raw documents at {RAW_DOCS_PATH}")

def explore_data_func():
    """Log exploration statistics of the raw document data."""
    if not os.path.exists(RAW_DOCS_PATH):
        raise FileNotFoundError(f"Missing input file: {RAW_DOCS_PATH}")
    df = pd.read_parquet(RAW_DOCS_PATH)
    print("Exploration Statistics:")
    print(df.describe())
    print(f"Shape: {df.shape}")

def clean_data_func():
    """Clean and standardize the raw document data."""
    if not os.path.exists(RAW_DOCS_PATH):
        raise FileNotFoundError(f"Missing input file: {RAW_DOCS_PATH}")
    df = pd.read_parquet(RAW_DOCS_PATH)
    # Simulate cleaning: lowercase text
    df['text'] = df['text'].str.lower()
    df.to_parquet(CLEANED_DOCS_PATH)
    print(f"Cleaned data saved to {CLEANED_DOCS_PATH}")

def extract_features_func():
    """Extract keyword features and related document metrics."""
    if not os.path.exists(CLEANED_DOCS_PATH):
        raise FileNotFoundError(f"Missing input file: {CLEANED_DOCS_PATH}")
    df = pd.read_parquet(CLEANED_DOCS_PATH)
    # Simulate feature extraction: word count
    df['word_count'] = df['text'].apply(lambda x: len(x.split()))
    df.to_parquet(PROCESSED_DOCS_PATH)
    print(f"Extracted features saved to {PROCESSED_DOCS_PATH}")

def validate_data_func():
    """Validate processed data against business rules."""
    if not os.path.exists(PROCESSED_DOCS_PATH):
        raise FileNotFoundError(f"Missing input file: {PROCESSED_DOCS_PATH}")
    df = pd.read_parquet(PROCESSED_DOCS_PATH)
    
    # Business rule: word_count must be > 0
    is_valid = (df['word_count'] > 0).all()
    validation_results = {"is_valid": is_valid, "row_count": len(df)}
    
    print(f"Validation Results: {validation_results}")
    return validation_results

def save_and_report_func(**context):
    """Export final results and generate the output report."""
    # Retrieve validation results from the validate_data task via XCom
    validation_results = context['ti'].xcom_pull(task_ids='validate_data')
    
    if not os.path.exists(PROCESSED_DOCS_PATH):
        raise FileNotFoundError(f"Missing input file: {PROCESSED_DOCS_PATH}")
    
    df = pd.read_parquet(PROCESSED_DOCS_PATH)
    
    # Add validation metadata to the report
    df['validation_status'] = "passed" if validation_results.get("is_valid") else "failed"
    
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
    description='Generate synthetic documents, clean, extract features, and report',
    schedule_interval=None,
    catchup=False,
    tags=['text_processing', 'de_001'],
) as dag:

    t1_generate_documents = PythonOperator(
        task_id='generate_documents',
        python_callable=generate_documents_func,
    )

    t2_explore_data = PythonOperator(
        task_id='explore_data',
        python_callable=explore_data_func,
    )

    t3_clean_data = PythonOperator(
        task_id='clean_data',
        python_callable=clean_data_func,
    )

    t4_extract_features = PythonOperator(
        task_id='extract_features',
        python_callable=extract_features_func,
    )

    t5_validate_data = PythonOperator(
        task_id='validate_data',
        python_callable=validate_data_func,
    )

    t6_save_and_report = PythonOperator(
        task_id='save_and_report',
        python_callable=save_and_report_func,
        provide_context=True,
    )

    # Topology: fan_out_fan_in
    # generate_documents -> explore_data (branch)
    # generate_documents -> clean_data (main)
    # clean_data -> extract_features
    # extract_features -> validate_data
    # extract_features -> save_and_report
    # validate_data -> save_and_report

    t1_generate_documents >> [t2_explore_data, t3_clean_data]
    t3_clean_data >> t4_extract_features
    t4_extract_features >> [t5_validate_data, t6_save_and_report]
    t5_validate_data >> t6_save_and_report