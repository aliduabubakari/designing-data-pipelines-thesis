from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.sensors.filesystem import FileSensor
import pandas as pd
import logging

def generate_documents():
    # Generate synthetic document data and save as parquet
    import pandas as pd
    import numpy as np
    
    # Create sample data
    np.random.seed(42)
    n_docs = 100
    data = {
        'doc_id': range(n_docs),
        'text': [f"Document {i} with some sample content for text processing." for i in range(n_docs)]
    }
    df = pd.DataFrame(data)
    df.to_parquet('/tmp/airflow_processing/raw_documents.parquet')
    logging.info("Generated documents and saved to /tmp/airflow_processing/raw_documents.parquet")

def explore_data():
    # Log exploration statistics of the raw document data
    df = pd.read_parquet('/tmp/airflow_processing/raw_documents.parquet')
    logging.info(f"Raw documents shape: {df.shape}")
    logging.info(f"Raw documents columns: {df.columns.tolist()}")
    logging.info(f"Sample data:\n{df.head()}")

def clean_data():
    # Clean and standardize the raw document data
    df = pd.read_parquet('/tmp/airflow_processing/raw_documents.parquet')
    
    # Basic cleaning: remove duplicates, handle missing values, standardize text
    df = df.drop_duplicates()
    df['text'] = df['text'].str.lower().str.strip()
    df = df.dropna()
    
    df.to_parquet('/tmp/airflow_processing/cleaned_documents.parquet')
    logging.info("Cleaned data and saved to /tmp/airflow_processing/cleaned_documents.parquet")

def extract_features():
    # Extract keyword features and document metrics
    df = pd.read_parquet('/tmp/airflow_processing/cleaned_documents.parquet')
    
    # Simple feature extraction: word count and unique word count
    df['word_count'] = df['text'].apply(lambda x: len(x.split()))
    df['unique_word_count'] = df['text'].apply(lambda x: len(set(x.split())))
    
    df.to_parquet('/tmp/airflow_processing/processed_documents.parquet')
    logging.info("Extracted features and saved to /tmp/airflow_processing/processed_documents.parquet")

def validate_data():
    # Validate processed data against business rules
    df = pd.read_parquet('/tmp/airflow_processing/processed_documents.parquet')
    
    # Basic validation checks
    validation_results = {
        'total_documents': len(df),
        'documents_with_text': len(df[df['text'].str.len() > 0]),
        'avg_word_count': df['word_count'].mean(),
        'validation_passed': True
    }
    
    # Check if any documents have no text
    if validation_results['documents_with_text'] == 0:
        validation_results['validation_passed'] = False
        logging.error("Validation failed: No documents with text content")
    
    logging.info(f"Validation results: {validation_results}")
    return validation_results

def save_and_report(**context):
    # Export final results and generate output report
    df = pd.read_parquet('/tmp/airflow_processing/processed_documents.parquet')
    validation_results = context['ti'].xcom_pull(task_ids='validate_data')
    
    # Save final output
    timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
    output_path = f'/tmp/airflow_processing/final_output_{timestamp}.csv'
    df.to_csv(output_path, index=False)
    
    # Generate report
    report_content = f"""
    Keyword Extraction Pipeline Report
    Generated at: {timestamp}
    
    Processing Summary:
    - Total documents processed: {len(df)}
    - Validation status: {'PASSED' if validation_results['validation_passed'] else 'FAILED'}
    - Average word count: {validation_results['avg_word_count']:.2f}
    
    Output saved to: {output_path}
    """
    
    logging.info(report_content)
    logging.info(f"Final output saved to {output_path}")

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

with DAG(
    'de_001_text_processing_keyword_extraction_from_documents',
    default_args=default_args,
    description='Keyword extraction pipeline for text processing',
    schedule_interval=None,
    start_date=datetime(2023, 1, 1),
    catchup=False,
    tags=['text_processing', 'keyword_extraction'],
) as dag:

    generate_documents_task = PythonOperator(
        task_id='generate_documents',
        python_callable=generate_documents,
        retries=1,
        retry_delay=timedelta(minutes=5),
    )

    explore_data_task = PythonOperator(
        task_id='explore_data',
        python_callable=explore_data,
        retries=1,
        retry_delay=timedelta(minutes=5),
    )

    clean_data_task = PythonOperator(
        task_id='clean_data',
        python_callable=clean_data,
        retries=1,
        retry_delay=timedelta(minutes=5),
    )

    extract_features_task = PythonOperator(
        task_id='extract_features',
        python_callable=extract_features,
        retries=1,
        retry_delay=timedelta(minutes=5),
    )

    validate_data_task = PythonOperator(
        task_id='validate_data',
        python_callable=validate_data,
        retries=1,
        retry_delay=timedelta(minutes=5),
    )

    save_and_report_task = PythonOperator(
        task_id='save_and_report',
        python_callable=save_and_report,
        retries=0,  # Unknown failure handling, using default
    )

    # Set up dependencies
    generate_documents_task >> explore_data_task
    generate_documents_task >> clean_data_task
    clean_data_task >> extract_features_task
    extract_features_task >> validate_data_task
    extract_features_task >> save_and_report_task
    validate_data_task >> save_and_report_task