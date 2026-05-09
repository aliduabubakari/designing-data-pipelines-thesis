from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.sensors.filesystem import FileSensor
import pandas as pd
import logging

def generate_documents():
    """Generate synthetic document data and save as parquet."""
    # Example synthetic data generation
    import numpy as np
    data = {
        'doc_id': range(100),
        'text': [f"Document number {i} with some content." for i in range(100)]
    }
    df = pd.DataFrame(data)
    df.to_parquet('/tmp/airflow_processing/raw_documents.parquet')
    logging.info("Generated raw documents.")

def explore_data():
    """Log exploration statistics of the raw document data."""
    df = pd.read_parquet('/tmp/airflow_processing/raw_documents.parquet')
    logging.info(f"Raw documents shape: {df.shape}")
    logging.info(f"Raw documents columns: {df.columns.tolist()}")
    logging.info(f"Raw documents sample:\n{df.head()}")

def clean_data():
    """Clean and standardize the raw document data."""
    df = pd.read_parquet('/tmp/airflow_processing/raw_documents.parquet')
    # Example cleaning: convert text to lowercase
    df['text'] = df['text'].str.lower()
    df.to_parquet('/tmp/airflow_processing/cleaned_documents.parquet')
    logging.info("Cleaned documents saved.")

def extract_features():
    """Extract keyword features and related document metrics."""
    df = pd.read_parquet('/tmp/airflow_processing/cleaned_documents.parquet')
    # Example feature extraction: word count
    df['word_count'] = df['text'].str.split().str.len()
    df.to_parquet('/tmp/airflow_processing/processed_documents.parquet')
    logging.info("Features extracted and saved.")

def validate_data():
    """Validate processed data against business rules."""
    df = pd.read_parquet('/tmp/airflow_processing/processed_documents.parquet')
    # Example validation: check for non-positive word counts
    validation_results = {
        'all_positive_word_count': (df['word_count'] > 0).all(),
        'total_documents': len(df)
    }
    logging.info(f"Validation results: {validation_results}")
    return validation_results

def save_and_report(**kwargs):
    """Export final results and generate the output report."""
    ti = kwargs['ti']
    validation_results = ti.xcom_pull(task_ids='validate_data')
    df = pd.read_parquet('/tmp/airflow_processing/processed_documents.parquet')
    # Export to CSV with timestamp
    timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
    output_path = f'/tmp/airflow_processing/final_output_{timestamp}.csv'
    df.to_csv(output_path, index=False)
    logging.info(f"Final output saved to {output_path}")
    logging.info(f"Validation results: {validation_results}")

default_args = {
    'owner': 'airflow',
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

with DAG(
    dag_id='de_001_text_processing_keyword_extraction_from_documents',
    default_args=default_args,
    description='Keyword extraction pipeline from documents',
    schedule_interval=None,
    start_date=datetime(2023, 1, 1),
    catchup=False,
    tags=['text_processing'],
) as dag:

    task_generate_documents = PythonOperator(
        task_id='generate_documents',
        python_callable=generate_documents,
    )

    task_explore_data = PythonOperator(
        task_id='explore_data',
        python_callable=explore_data,
    )

    task_clean_data = PythonOperator(
        task_id='clean_data',
        python_callable=clean_data,
    )

    task_extract_features = PythonOperator(
        task_id='extract_features',
        python_callable=extract_features,
    )

    task_validate_data = PythonOperator(
        task_id='validate_data',
        python_callable=validate_data,
    )

    task_save_and_report = PythonOperator(
        task_id='save_and_report',
        python_callable=save_and_report,
    )

    # Set dependencies
    task_generate_documents >> task_explore_data
    task_generate_documents >> task_clean_data
    task_clean_data >> task_extract_features
    task_extract_features >> task_validate_data
    task_extract_features >> task_save_and_report
    task_validate_data >> task_save_and_report