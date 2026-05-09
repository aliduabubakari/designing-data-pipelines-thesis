from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.empty import EmptyOperator
from airflow.sensors.filesystem import FileSensor
import pandas as pd
import numpy as np
import logging
import os

# Default arguments for the DAG
default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

# Define the DAG
with DAG(
    dag_id='de_001_text_processing_keyword_extraction_from_documents',
    default_args=default_args,
    description='Keyword extraction pipeline: generate, clean, extract features, validate, and report.',
    schedule_interval=None,  # Unknown schedule, set to None
    start_date=datetime(2023, 1, 1),
    catchup=False,  # Unknown catchup, set to False
    tags=['text_processing', 'keyword_extraction'],
) as dag:

    # Define the processing directory
    processing_dir = '/tmp/airflow_processing'
    raw_documents_path = os.path.join(processing_dir, 'raw_documents.parquet')
    cleaned_documents_path = os.path.join(processing_dir, 'cleaned_documents.parquet')
    processed_documents_path = os.path.join(processing_dir, 'processed_documents.parquet')
    final_output_pattern = os.path.join(processing_dir, 'final_output_*.csv')

    # Helper function to generate synthetic documents
    def generate_documents_func(**kwargs):
        logging.info("Generating synthetic document data.")
        # Create synthetic data: 100 documents with random text
        np.random.seed(42)
        num_docs = 100
        documents = []
        for i in range(num_docs):
            # Generate random text (simplified)
            text = f"Document {i}: This is a sample text about topic {np.random.randint(1, 10)}."
            documents.append({'doc_id': i, 'text': text, 'length': len(text)})
        df = pd.DataFrame(documents)
        # Ensure directory exists
        os.makedirs(processing_dir, exist_ok=True)
        df.to_parquet(raw_documents_path, index=False)
        logging.info(f"Generated {num_docs} documents and saved to {raw_documents_path}")

    # Task: generate_documents
    generate_documents = PythonOperator(
        task_id='generate_documents',
        python_callable=generate_documents_func,
        retries=1,
        retry_delay=timedelta(minutes=5),
    )

    # Helper function for exploration
    def explore_data_func(**kwargs):
        logging.info("Exploring raw document data.")
        # Load the raw data
        df = pd.read_parquet(raw_documents_path)
        # Log basic statistics
        logging.info(f"Number of documents: {len(df)}")
        logging.info(f"Columns: {df.columns.tolist()}")
        logging.info(f"Text length stats: mean={df['length'].mean()}, min={df['length'].min()}, max={df['length'].max()}")
        # No output persisted

    # Task: explore_data
    explore_data = PythonOperator(
        task_id='explore_data',
        python_callable=explore_data_func,
        retries=1,
        retry_delay=timedelta(minutes=5),
    )

    # Helper function for cleaning data
    def clean_data_func(**kwargs):
        logging.info("Cleaning and standardizing raw document data.")
        df = pd.read_parquet(raw_documents_path)
        # Example cleaning steps: lowercasing text, removing extra spaces
        df['text_cleaned'] = df['text'].str.lower().str.strip()
        # Drop the original text column for simplicity
        df = df.drop(columns=['text'])
        df.rename(columns={'text_cleaned': 'text'}, inplace=True)
        # Save cleaned data
        df.to_parquet(cleaned_documents_path, index=False)
        logging.info(f"Cleaned data saved to {cleaned_documents_path}")

    # Task: clean_data
    clean_data = PythonOperator(
        task_id='clean_data',
        python_callable=clean_data_func,
        retries=1,
        retry_delay=timedelta(minutes=5),
    )

    # Helper function for feature extraction
    def extract_features_func(**kwargs):
        logging.info("Extracting keyword features and document metrics.")
        df = pd.read_parquet(cleaned_documents_path)
        # Simulate keyword extraction: count words and compute some metrics
        df['word_count'] = df['text'].str.split().str.len()
        df['unique_words'] = df['text'].apply(lambda x: len(set(x.split())))
        # Simulate keyword extraction: assume keywords are the first 3 words
        df['keywords'] = df['text'].apply(lambda x: ' '.join(x.split()[:3]))
        # Save processed data
        df.to_parquet(processed_documents_path, index=False)
        logging.info(f"Processed data with features saved to {processed_documents_path}")

    # Task: extract_features
    extract_features = PythonOperator(
        task_id='extract_features',
        python_callable=extract_features_func,
        retries=1,
        retry_delay=timedelta(minutes=5),
    )

    # Helper function for validation
    def validate_data_func(**kwargs):
        logging.info("Validating processed data against business rules.")
        df = pd.read_parquet(processed_documents_path)
        # Example validation rules
        validation_results = {}
        # Rule 1: All word counts should be positive
        validation_results['all_word_counts_positive'] = (df['word_count'] > 0).all()
        # Rule 2: No duplicate doc_ids
        validation_results['no_duplicate_doc_ids'] = df['doc_id'].is_unique
        # Rule 3: Text length should be less than 1000 characters
        validation_results['text_length_lt_1000'] = (df['text'].str.len() < 1000).all()
        # Push validation results to XCom
        kwargs['ti'].xcom_push(key='validation_results', value=validation_results)
        logging.info(f"Validation results: {validation_results}")

    # Task: validate_data
    validate_data = PythonOperator(
        task_id='validate_data',
        python_callable=validate_data_func,
        retries=1,
        retry_delay=timedelta(minutes=5),
    )

    # Helper function for saving and reporting
    def save_and_report_func(**kwargs):
        logging.info("Exporting final results and generating report.")
        ti = kwargs['ti']
        # Pull validation results from XCom
        validation_results = ti.xcom_pull(task_ids='validate_data', key='validation_results')
        # Load processed data
        df = pd.read_parquet(processed_documents_path)
        # Add validation summary as a column
        df['validation_passed'] = all(validation_results.values())
        # Generate final output file with timestamp
        timestamp = datetime.now().strftime('%Y%m%d_%H%M%S')
        final_output_path = os.path.join(processing_dir, f'final_output_{timestamp}.csv')
        df.to_csv(final_output_path, index=False)
        logging.info(f"Final report saved to {final_output_path}")
        # Log validation summary
        logging.info(f"Validation summary: {validation_results}")

    # Task: save_and_report
    save_and_report = PythonOperator(
        task_id='save_and_report',
        python_callable=save_and_report_func,
        retries=0,  # Unknown retries, set to 0
    )

    # Define dependencies
    generate_documents >> explore_data
    generate_documents >> clean_data
    clean_data >> extract_features
    extract_features >> validate_data
    extract_features >> save_and_report
    validate_data >> save_and_report