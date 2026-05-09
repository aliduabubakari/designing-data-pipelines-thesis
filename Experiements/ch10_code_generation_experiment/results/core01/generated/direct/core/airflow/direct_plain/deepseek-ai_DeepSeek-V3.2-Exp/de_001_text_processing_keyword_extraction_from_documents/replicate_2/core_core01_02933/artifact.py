import pendulum
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.empty import EmptyOperator
from airflow.exceptions import AirflowSkipException
from datetime import timedelta
import pandas as pd
import numpy as np
import os
import logging

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

def generate_documents_func(**kwargs):
    """Generate synthetic document data."""
    output_path = '/tmp/airflow_processing/raw_documents.parquet'
    os.makedirs('/tmp/airflow_processing', exist_ok=True)
    np.random.seed(42)
    num_docs = 100
    data = {
        'doc_id': range(num_docs),
        'text': [f'This is synthetic document number {i} with some keywords.' for i in range(num_docs)],
        'category': np.random.choice(['A', 'B', 'C'], size=num_docs),
        'length': np.random.randint(50, 500, size=num_docs)
    }
    df = pd.DataFrame(data)
    df.to_parquet(output_path, index=False)
    logging.info(f"Generated {num_docs} documents saved to {output_path}")

def explore_data_func(**kwargs):
    """Log exploration statistics of the raw document data."""
    input_path = '/tmp/airflow_processing/raw_documents.parquet'
    if not os.path.exists(input_path):
        raise FileNotFoundError(f"Input file not found: {input_path}")
    df = pd.read_parquet(input_path)
    logging.info(f"Raw data shape: {df.shape}")
    logging.info(f"Columns: {df.columns.tolist()}")
    logging.info(f"Category distribution:\n{df['category'].value_counts()}")
    logging.info(f"Text length stats: min={df['length'].min()}, max={df['length'].max()}, mean={df['length'].mean():.2f}")

def clean_data_func(**kwargs):
    """Clean and standardize the raw document data."""
    input_path = '/tmp/airflow_processing/raw_documents.parquet'
    output_path = '/tmp/airflow_processing/cleaned_documents.parquet'
    if not os.path.exists(input_path):
        raise FileNotFoundError(f"Input file not found: {input_path}")
    df = pd.read_parquet(input_path)
    df_clean = df.copy()
    df_clean['text'] = df_clean['text'].str.lower().str.strip()
    df_clean = df_clean.dropna()
    df_clean = df_clean[df_clean['length'] > 0]
    df_clean.to_parquet(output_path, index=False)
    logging.info(f"Cleaned data shape: {df_clean.shape}, saved to {output_path}")

def extract_features_func(**kwargs):
    """Extract keyword features and related document metrics."""
    input_path = '/tmp/airflow_processing/cleaned_documents.parquet'
    output_path = '/tmp/airflow_processing/processed_documents.parquet'
    if not os.path.exists(input_path):
        raise FileNotFoundError(f"Input file not found: {input_path}")
    df = pd.read_parquet(input_path)
    df_processed = df.copy()
    keywords = ['synthetic', 'document', 'keywords']
    for kw in keywords:
        df_processed[f'contains_{kw}'] = df_processed['text'].str.contains(kw).astype(int)
    df_processed['word_count'] = df_processed['text'].str.split().str.len()
    df_processed['unique_words'] = df_processed['text'].apply(lambda x: len(set(x.split())))
    df_processed.to_parquet(output_path, index=False)
    logging.info(f"Processed data shape: {df_processed.shape}, saved to {output_path}")

def validate_data_func(**kwargs):
    """Validate processed data against business rules."""
    input_path = '/tmp/airflow_processing/processed_documents.parquet'
    if not os.path.exists(input_path):
        raise FileNotFoundError(f"Input file not found: {input_path}")
    df = pd.read_parquet(input_path)
    validation_results = {
        'total_records': len(df),
        'records_with_keywords': int(df['contains_keywords'].sum()),
        'all_have_category': df['category'].notnull().all(),
        'word_count_positive': (df['word_count'] > 0).all(),
        'validation_passed': True
    }
    if validation_results['total_records'] == 0:
        validation_results['validation_passed'] = False
        logging.error("Validation failed: No records found.")
    if not validation_results['word_count_positive']:
        validation_results['validation_passed'] = False
        logging.error("Validation failed: Some documents have zero word count.")
    logging.info(f"Validation results: {validation_results}")
    kwargs['ti'].xcom_push(key='validation_results', value=validation_results)
    return validation_results['validation_passed']

def save_and_report_func(**kwargs):
    """Export final results and generate the output report."""
    input_path = '/tmp/airflow_processing/processed_documents.parquet'
    if not os.path.exists(input_path):
        raise FileNotFoundError(f"Input file not found: {input_path}")
    df = pd.read_parquet(input_path)
    validation_results = kwargs['ti'].xcom_pull(key='validation_results', task_ids='validate_data')
    if not validation_results.get('validation_passed', False):
        logging.warning("Validation did not pass, but proceeding with report generation.")
    timestamp = pendulum.now().strftime('%Y%m%d_%H%M%S')
    output_path = f'/tmp/airflow_processing/final_output_{timestamp}.csv'
    df.to_csv(output_path, index=False)
    report_path = f'/tmp/airflow_processing/report_{timestamp}.txt'
    with open(report_path, 'w') as f:
        f.write(f"Keyword Extraction Pipeline Report\n")
        f.write(f"Generated at: {timestamp}\n")
        f.write(f"Total documents processed: {len(df)}\n")
        f.write(f"Validation results: {validation_results}\n")
    logging.info(f"Final output saved to {output_path}")
    logging.info(f"Report saved to {report_path}")

with DAG(
    dag_id='de_001_text_processing_keyword_extraction_from_documents',
    default_args=default_args,
    description='Generate synthetic documents, clean and standardize them, extract keyword features, validate the processed data, and produce a final report.',
    schedule_interval=None,
    start_date=pendulum.datetime(2023, 1, 1, tz="UTC"),
    catchup=False,
    tags=['text_processing', 'keyword_extraction'],
) as dag:

    start = EmptyOperator(task_id='start')
    end = EmptyOperator(task_id='end')

    generate_documents = PythonOperator(
        task_id='generate_documents',
        python_callable=generate_documents_func,
        retries=1,
        retry_delay=timedelta(minutes=5),
    )

    explore_data = PythonOperator(
        task_id='explore_data',
        python_callable=explore_data_func,
        retries=1,
        retry_delay=timedelta(minutes=5),
    )

    clean_data = PythonOperator(
        task_id='clean_data',
        python_callable=clean_data_func,
        retries=1,
        retry_delay=timedelta(minutes=5),
    )

    extract_features = PythonOperator(
        task_id='extract_features',
        python_callable=extract_features_func,
        retries=1,
        retry_delay=timedelta(minutes=5),
    )

    validate_data = PythonOperator(
        task_id='validate_data',
        python_callable=validate_data_func,
        retries=1,
        retry_delay=timedelta(minutes=5),
    )

    save_and_report = PythonOperator(
        task_id='save_and_report',
        python_callable=save_and_report_func,
        retries=0,
    )

    start >> generate_documents
    generate_documents >> explore_data
    generate_documents >> clean_data
    clean_data >> extract_features
    extract_features >> validate_data
    extract_features >> save_and_report
    validate_data >> save_and_report
    explore_data >> end
    save_and_report >> end