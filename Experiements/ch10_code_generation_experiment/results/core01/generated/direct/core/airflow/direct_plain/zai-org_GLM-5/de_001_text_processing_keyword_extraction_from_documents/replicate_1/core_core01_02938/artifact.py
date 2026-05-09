"""
Keyword Extraction Pipeline

Pipeline ID: de_001_text_processing_keyword_extraction_from_documents
Name: keyword_extraction_pipeline
Purpose: Generate synthetic documents, clean and standardize them, extract keyword features,
         validate the processed data, and produce a final report.
"""

from datetime import datetime, timedelta
import os
import logging
import pandas as pd

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.utils.dates import days_ago

# Default arguments for the DAG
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
    os.makedirs(PROCESSING_DIR, exist_ok=True)
    
    # Generate synthetic document data
    data = {
        'document_id': range(1, 101),
        'title': [f'Document {i}' for i in range(1, 101)],
        'content': [
            f'This is the content of document {i} with some keywords and text.'
            for i in range(1, 101)
        ],
        'created_at': [datetime.now() - timedelta(days=i) for i in range(100, 0, -1)]
    }
    df = pd.DataFrame(data)
    
    output_path = os.path.join(PROCESSING_DIR, 'raw_documents.parquet')
    df.to_parquet(output_path, index=False)
    logging.info(f"Generated {len(df)} synthetic documents at {output_path}")
    return output_path


def explore_data(**context):
    """Log exploration statistics of the raw document data."""
    input_path = os.path.join(PROCESSING_DIR, 'raw_documents.parquet')
    
    if not os.path.exists(input_path):
        raise FileNotFoundError(f"Raw documents not found at {input_path}")
    
    df = pd.read_parquet(input_path)
    
    # Log exploration statistics
    logging.info("Exploring raw document data:")
    logging.info(f"  - Total documents: {len(df)}")
    logging.info(f"  - Columns: {list(df.columns)}")
    logging.info(f"  - Data types: {df.dtypes.to_dict()}")
    logging.info(f"  - Memory usage: {df.memory_usage(deep=True).sum() / 1024:.2f} KB")
    
    return "Exploration completed"


def clean_data(**context):
    """Clean and standardize the raw document data."""
    input_path = os.path.join(PROCESSING_DIR, 'raw_documents.parquet')
    output_path = os.path.join(PROCESSING_DIR, 'cleaned_documents.parquet')
    
    if not os.path.exists(input_path):
        raise FileNotFoundError(f"Raw documents not found at {input_path}")
    
    df = pd.read_parquet(input_path)
    
    # Clean and standardize data
    df['title'] = df['title'].str.strip().str.lower()
    df['content'] = df['content'].str.strip().str.lower()
    df = df.drop_duplicates(subset=['document_id'])
    df = df.dropna()
    
    df.to_parquet(output_path, index=False)
    logging.info(f"Cleaned {len(df)} documents and saved to {output_path}")
    
    return output_path


def extract_features(**context):
    """Extract keyword features and related document metrics from the cleaned dataset."""
    input_path = os.path.join(PROCESSING_DIR, 'cleaned_documents.parquet')
    output_path = os.path.join(PROCESSING_DIR, 'processed_documents.parquet')
    
    if not os.path.exists(input_path):
        raise FileNotFoundError(f"Cleaned documents not found at {input_path}")
    
    df = pd.read_parquet(input_path)
    
    # Extract keyword features
    df['word_count'] = df['content'].str.split().str.len()
    df['char_count'] = df['content'].str.len()
    df['avg_word_length'] = df['content'].apply(
        lambda x: sum(len(w) for w in x.split()) / len(x.split()) if x.split() else 0
    )
    
    # Extract keywords (simple implementation - first 5 words as keywords)
    df['keywords'] = df['content'].str.split().apply(lambda x: ' '.join(x[:5]) if x else '')
    
    df.to_parquet(output_path, index=False)
    logging.info(f"Extracted features from {len(df)} documents and saved to {output_path}")
    
    return output_path


def validate_data(**context):
    """Validate processed data against business rules."""
    input_path = os.path.join(PROCESSING_DIR, 'processed_documents.parquet')
    
    if not os.path.exists(input_path):
        raise FileNotFoundError(f"Processed documents not found at {input_path}")
    
    df = pd.read_parquet(input_path)
    
    validation_results = {
        'total_documents': len(df),
        'valid_documents': 0,
        'invalid_documents': 0,
        'validation_errors': []
    }
    
    # Business rule validations
    for idx, row in df.iterrows():
        is_valid = True
        errors = []
        
        # Rule 1: Document must have content
        if not row['content'] or len(str(row['content']).strip()) == 0:
            is_valid = False
            errors.append(f"Document {row['document_id']}: Empty content")
        
        # Rule 2: Word count must be positive
        if row['word_count'] <= 0:
            is_valid = False
            errors.append(f"Document {row['document_id']}: Invalid word count")
        
        if is_valid:
            validation_results['valid_documents'] += 1
        else:
            validation_results['invalid_documents'] += 1
            validation_results['validation_errors'].extend(errors)
    
    # Push validation results to XCom for downstream tasks
    context['ti'].xcom_push(key='validation_results', value=validation_results)
    
    logging.info("Validation completed:")
    logging.info(f"  - Total documents: {validation_results['total_documents']}")
    logging.info(f"  - Valid documents: {validation_results['valid_documents']}")
    logging.info(f"  - Invalid documents: {validation_results['invalid_documents']}")
    
    if validation_results['invalid_documents'] > 0:
        logging.warning(f"  - Validation errors: {len(validation_results['validation_errors'])}")
    
    return validation_results


def save_and_report(**context):
    """Export final results and generate the output report."""
    input_path = os.path.join(PROCESSING_DIR, 'processed_documents.parquet')
    
    # Pull validation results from XCom
    ti = context['ti']
    validation_results = ti.xcom_pull(key='validation_results', task_ids='validate_data')
    
    if not os.path.exists(input_path):
        raise FileNotFoundError(f"Processed documents not found at {input_path}")
    
    df = pd.read_parquet(input_path)
    
    # Generate output files
    timestamp = datetime.now().strftime('%Y%m%d_%H%M%S')
    output_file = os.path.join(PROCESSING_DIR, f'final_output_{timestamp}.csv')
    
    # Select relevant columns for final output
    output_df = df[['document_id', 'title', 'keywords', 'word_count', 'char_count', 'avg_word_length']]
    output_df.to_csv(output_file, index=False)
    
    logging.info(f"Final output saved to {output_file}")
    
    # Generate summary report
    report_lines = [
        "=== Keyword Extraction Pipeline Report ===",
        f"Generated at: {datetime.now().isoformat()}",
        f"Total documents processed: {len(df)}",
        f"Validation results: {validation_results}",
        f"Output file: {output_file}",
        "=== End of Report ==="
    ]
    
    report = '\n'.join(report_lines)
    logging.info(report)
    
    return output_file


# Define the DAG
with DAG(
    dag_id='de_001_text_processing_keyword_extraction_from_documents',
    default_args=default_args,
    description='Keyword Extraction Pipeline - Generate synthetic documents, clean and standardize them, extract keyword features, validate the processed data, and produce a final report.',
    schedule_interval=None,
    start_date=days_ago(1),
    catchup=False,
    tags=['text_processing', 'keyword_extraction', 'batch'],
) as dag:
    
    # Task definitions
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
    
    # Define dependencies
    # Fan-out: generate_documents branches to explore_data and clean_data
    generate_documents_task >> [explore_data_task, clean_data_task]
    
    # Main processing branch
    clean_data_task >> extract_features_task
    
    # Fan-in: save_and_report waits for both extract_features and validate_data
    extract_features_task >> validate_data_task
    [extract_features_task, validate_data_task] >> save_and_report_task