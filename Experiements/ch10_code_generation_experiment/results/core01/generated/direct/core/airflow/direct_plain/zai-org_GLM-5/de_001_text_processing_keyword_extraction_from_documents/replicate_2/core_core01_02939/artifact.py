from datetime import datetime, timedelta
from pathlib import Path
import logging
import re

import pandas as pd
from airflow import DAG
from airflow.operators.python import PythonOperator

# Default arguments
default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

# Processing directory
PROCESSING_DIR = '/tmp/airflow_processing'


def generate_documents(**context):
    """Generate synthetic document data."""
    Path(PROCESSING_DIR).mkdir(parents=True, exist_ok=True)
    
    # Generate synthetic documents
    documents = pd.DataFrame({
        'id': range(1, 101),
        'text': [f'Document {i} content for keyword extraction analysis.' for i in range(1, 101)],
        'metadata': [{'source': 'synthetic', 'batch': 1} for _ in range(100)]
    })
    
    output_path = f'{PROCESSING_DIR}/raw_documents.parquet'
    documents.to_parquet(output_path, index=False)
    logging.info(f'Generated {len(documents)} synthetic documents to {output_path}')
    return output_path


def explore_data(**context):
    """Log exploration statistics of the raw document data."""
    input_path = f'{PROCESSING_DIR}/raw_documents.parquet'
    
    df = pd.read_parquet(input_path)
    
    logging.info(f'Document count: {len(df)}')
    logging.info(f'Columns: {df.columns.tolist()}')
    logging.info(f'Data types: {df.dtypes.to_dict()}')
    logging.info(f'Sample document: {df.iloc[0].to_dict()}')
    
    return 'exploration_complete'


def clean_data(**context):
    """Clean and standardize the raw document data."""
    Path(PROCESSING_DIR).mkdir(parents=True, exist_ok=True)
    
    input_path = f'{PROCESSING_DIR}/raw_documents.parquet'
    output_path = f'{PROCESSING_DIR}/cleaned_documents.parquet'
    
    df = pd.read_parquet(input_path)
    
    # Clean and standardize
    df['text'] = df['text'].str.lower().str.strip()
    df['text_length'] = df['text'].str.len()
    df['word_count'] = df['text'].str.split().str.len()
    
    df.to_parquet(output_path, index=False)
    logging.info(f'Cleaned {len(df)} documents to {output_path}')
    return output_path


def extract_features(**context):
    """Extract keyword features and related document metrics from the cleaned dataset."""
    Path(PROCESSING_DIR).mkdir(parents=True, exist_ok=True)
    
    input_path = f'{PROCESSING_DIR}/cleaned_documents.parquet'
    output_path = f'{PROCESSING_DIR}/processed_documents.parquet'
    
    df = pd.read_parquet(input_path)
    
    # Extract keyword features (words with 4+ characters)
    def extract_keywords(text):
        words = re.findall(r'\b\w{4,}\b', str(text))
        return ' '.join(words)
    
    df['keywords'] = df['text'].apply(extract_keywords)
    df['keyword_count'] = df['keywords'].apply(lambda x: len(x.split()) if x else 0)
    
    df.to_parquet(output_path, index=False)
    logging.info(f'Extracted features for {len(df)} documents to {output_path}')
    return output_path


def validate_data(**context):
    """Validate processed data against business rules."""
    input_path = f'{PROCESSING_DIR}/processed_documents.parquet'
    
    df = pd.read_parquet(input_path)
    
    validation_results = {
        'total_documents': len(df),
        'valid_documents': len(df[df['text_length'] > 0]),
        'documents_with_keywords': len(df[df['keyword_count'] > 0]),
        'validation_passed': True
    }
    
    logging.info(f'Validation results: {validation_results}')
    
    # Push validation results to XCom
    context['ti'].xcom_push(key='validation_results', value=validation_results)
    return validation_results


def save_and_report(**context):
    """Export final results and generate the output report."""
    input_path = f'{PROCESSING_DIR}/processed_documents.parquet'
    
    # Pull validation results from XCom
    ti = context['ti']
    validation_results = ti.xcom_pull(task_ids='validate_data', key='validation_results')
    
    df = pd.read_parquet(input_path)
    
    # Generate output files
    timestamp = datetime.now().strftime('%Y%m%d_%H%M%S')
    output_path = f'{PROCESSING_DIR}/final_output_{timestamp}.csv'
    
    df.to_csv(output_path, index=False)
    logging.info(f'Saved final output to {output_path}')
    
    # Generate report
    report = {
        'processing_timestamp': timestamp,
        'total_documents': len(df),
        'validation_results': validation_results,
        'output_file': output_path
    }
    
    logging.info(f'Final report: {report}')
    return report


with DAG(
    dag_id='de_001_text_processing_keyword_extraction_from_documents',
    default_args=default_args,
    description='Keyword Extraction Pipeline - Generate synthetic documents, clean and standardize them, extract keyword features, validate the processed data, and produce a final report.',
    schedule_interval=None,
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=['text_processing', 'keyword_extraction', 'batch'],
) as dag:
    
    generate_documents_task = PythonOperator(
        task_id='generate_documents',
        python_callable=generate_documents,
    )
    
    explore_data_task = PythonOperator(
        task_id='explore_data',
        python_callable=explore_data,
    )
    
    clean_data_task = PythonOperator(
        task_id='clean_data',
        python_callable=clean_data,
    )
    
    extract_features_task = PythonOperator(
        task_id='extract_features',
        python_callable=extract_features,
    )
    
    validate_data_task = PythonOperator(
        task_id='validate_data',
        python_callable=validate_data,
    )
    
    save_and_report_task = PythonOperator(
        task_id='save_and_report',
        python_callable=save_and_report,
    )
    
    # Set up dependencies
    # generate_documents fans out to explore_data and clean_data
    generate_documents_task >> [explore_data_task, clean_data_task]
    
    # clean_data flows to extract_features
    clean_data_task >> extract_features_task
    
    # extract_features flows to validate_data
    extract_features_task >> validate_data_task
    
    # save_and_report depends on both extract_features and validate_data
    [extract_features_task, validate_data_task] >> save_and_report_task