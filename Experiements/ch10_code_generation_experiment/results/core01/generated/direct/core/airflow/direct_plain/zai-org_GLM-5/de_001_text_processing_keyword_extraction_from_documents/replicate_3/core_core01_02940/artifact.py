"""
Keyword Extraction Pipeline DAG

Pipeline ID: de_001_text_processing_keyword_extraction_from_documents
Purpose: Generate synthetic documents, clean and standardize them,
         extract keyword features, validate the processed data,
         and produce a final report.
"""

from datetime import datetime, timedelta
from pathlib import Path
import logging

import pandas as pd

from airflow import DAG
from airflow.operators.python import PythonOperator

# Constants
PROCESSING_DIR = Path("/tmp/airflow_processing")
RAW_DOCUMENTS_PATH = PROCESSING_DIR / "raw_documents.parquet"
CLEANED_DOCUMENTS_PATH = PROCESSING_DIR / "cleaned_documents.parquet"
PROCESSED_DOCUMENTS_PATH = PROCESSING_DIR / "processed_documents.parquet"

# Default arguments
default_args = {
    "owner": "airflow",
    "depends_on_past": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
}

# Logger
logger = logging.getLogger(__name__)


def generate_documents(**kwargs):
    """Generate synthetic document data."""
    import numpy as np

    PROCESSING_DIR.mkdir(parents=True, exist_ok=True)

    num_documents = 100
    documents = []
    for i in range(num_documents):
        documents.append({
            "id": i,
            "title": f"Document {i}",
            "content": f"This is the content of document {i}. " * 10,
            "author": f"Author {i % 10}",
            "created_date": datetime.now() - timedelta(days=np.random.randint(1, 365))
        })

    df = pd.DataFrame(documents)
    df.to_parquet(RAW_DOCUMENTS_PATH, index=False)
    logger.info(f"Generated {num_documents} synthetic documents to {RAW_DOCUMENTS_PATH}")
    return str(RAW_DOCUMENTS_PATH)


def explore_data(**kwargs):
    """Log exploration statistics of the raw document data."""
    df = pd.read_parquet(RAW_DOCUMENTS_PATH)

    logger.info(f"Document count: {len(df)}")
    logger.info(f"Columns: {df.columns.tolist()}")
    logger.info(f"Data types:\n{df.dtypes}")
    logger.info(f"Missing values:\n{df.isnull().sum()}")
    logger.info(f"Sample data:\n{df.head()}")

    if 'content' in df.columns:
        df['content_length'] = df['content'].str.len()
        logger.info(f"Content length stats:\n{df['content_length'].describe()}")

    logger.info("Data exploration completed")


def clean_data(**kwargs):
    """Clean and standardize the raw document data."""
    df = pd.read_parquet(RAW_DOCUMENTS_PATH)

    df = df.drop_duplicates()

    for col in df.select_dtypes(include=['object']).columns:
        df[col] = df[col].str.strip()

    if 'content' in df.columns:
        df['content'] = df['content'].str.lower()
        df['content'] = df['content'].str.replace(r'[^\w\s]', '', regex=True)

    if 'title' in df.columns:
        df['title'] = df['title'].str.strip()

    df = df.fillna('')

    df.to_parquet(CLEANED_DOCUMENTS_PATH, index=False)
    logger.info(f"Cleaned data saved to {CLEANED_DOCUMENTS_PATH}")
    return str(CLEANED_DOCUMENTS_PATH)


def extract_features(**kwargs):
    """Extract keyword features and related document metrics from the cleaned dataset."""
    from collections import Counter
    import re

    df = pd.read_parquet(CLEANED_DOCUMENTS_PATH)

    def extract_keywords(text):
        words = re.findall(r'\b\w+\b', str(text).lower())
        stop_words = {
            'the', 'a', 'an', 'is', 'are', 'was', 'were', 'be', 'been',
            'being', 'have', 'has', 'had', 'do', 'does', 'did', 'will',
            'would', 'could', 'should', 'may', 'might', 'must', 'shall',
            'can', 'need', 'dare', 'ought', 'used', 'to', 'of', 'in',
            'for', 'on', 'with', 'at', 'by', 'from', 'as', 'into',
            'through', 'during', 'before', 'after', 'above', 'below',
            'between', 'under', 'again', 'further', 'then', 'once', 'this'
        }
        words = [w for w in words if w not in stop_words and len(w) > 2]
        word_freq = Counter(words)
        return [word for word, _ in word_freq.most_common(10)]

    df['keywords'] = df['content'].apply(extract_keywords)
    df['word_count'] = df['content'].str.split().str.len()
    df['char_count'] = df['content'].str.len()
    df['keyword_count'] = df['keywords'].str.len()
    df['keyword_density'] = df['keyword_count'] / df['word_count']

    df.to_parquet(PROCESSED_DOCUMENTS_PATH, index=False)
    logger.info(f"Feature extraction completed, saved to {PROCESSED_DOCUMENTS_PATH}")
    return str(PROCESSED_DOCUMENTS_PATH)


def validate_data(**kwargs):
    """Validate processed data against business rules."""
    df = pd.read_parquet(PROCESSED_DOCUMENTS_PATH)

    validation_results = {
        "total_records": len(df),
        "valid_records": 0,
        "invalid_records": 0,
        "validation_errors": []
    }

    errors = []

    empty_content = df[df['content'].str.len() == 0]
    if len(empty_content) > 0:
        errors.append(f"Found {len(empty_content)} records with empty content")

    missing_keywords = df[df['keywords'].str.len() == 0]
    if len(missing_keywords) > 0:
        errors.append(f"Found {len(missing_keywords)} records with no keywords")

    invalid_word_count = df[df['word_count'] <= 0]
    if len(invalid_word_count) > 0:
        errors.append(f"Found {len(invalid_word_count)} records with invalid word count")

    invalid_density = df[(df['keyword_density'] < 0) | (df['keyword_density'] > 1)]
    if len(invalid_density) > 0:
        errors.append(f"Found {len(invalid_density)} records with invalid keyword density")

    validation_results["validation_errors"] = errors
    validation_results["valid_records"] = len(df) - len(errors)
    validation_results["invalid_records"] = len(errors)

    ti = kwargs['ti']
    ti.xcom_push(key='validation_results', value=validation_results)

    logger.info(f"Validation completed: {validation_results}")
    return validation_results


def save_and_report(**kwargs):
    """Export final results and generate the output report."""
    ti = kwargs['ti']
    validation_results = ti.xcom_pull(key='validation_results', task_ids='validate_data')

    df = pd.read_parquet(PROCESSED_DOCUMENTS_PATH)

    timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")

    output_path = PROCESSING_DIR / f"final_output_{timestamp}.csv"
    df.to_csv(output_path, index=False)
    logger.info(f"Final output saved to {output_path}")

    report_lines = [
        "=" * 50,
        "KEYWORD EXTRACTION PIPELINE REPORT",
        "=" * 50,
        f"Generated: {datetime.now().isoformat()}",
        f"Total Documents Processed: {len(df)}",
        f"Validation Results: {validation_results}",
        "",
        "Document Statistics:",
        f"  - Average Word Count: {df['word_count'].mean():.2f}",
        f"  - Average Character Count: {df['char_count'].mean():.2f}",
        f"  - Average Keywords per Document: {df['keyword_count'].mean():.2f}",
        f"  - Average Keyword Density: {df['keyword_density'].mean():.4f}",
        "",
        "Output Files:",
        f"  - Raw Documents: {RAW_DOCUMENTS_PATH}",
        f"  - Cleaned Documents: {CLEANED_DOCUMENTS_PATH}",
        f"  - Processed Documents: {PROCESSED_DOCUMENTS_PATH}",
        f"  - Final Output: {output_path}",
        "=" * 50,
    ]

    report = "\n".join(report_lines)
    logger.info(report)

    report_path = PROCESSING_DIR / f"report_{timestamp}.txt"
    with open(report_path, 'w') as f:
        f.write(report)

    logger.info(f"Report saved to {report_path}")
    return str(output_path)


with DAG(
    dag_id="de_001_text_processing_keyword_extraction_from_documents",
    default_args=default_args,
    description="Keyword Extraction Pipeline - Generate synthetic documents, clean, extract features, validate, and report",
    schedule_interval=None,
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=["text_processing", "keyword_extraction", "batch"],
) as dag:

    generate_documents_task = PythonOperator(
        task_id="generate_documents",
        python_callable=generate_documents,
    )

    explore_data_task = PythonOperator(
        task_id="explore_data",
        python_callable=explore_data,
    )

    clean_data_task = PythonOperator(
        task_id="clean_data",
        python_callable=clean_data,
    )

    extract_features_task = PythonOperator(
        task_id="extract_features",
        python_callable=extract_features,
    )

    validate_data_task = PythonOperator(
        task_id="validate_data",
        python_callable=validate_data,
    )

    save_and_report_task = PythonOperator(
        task_id="save_and_report",
        python_callable=save_and_report,
    )

    # Task dependencies
    # Fan-out: generate_documents -> explore_data, clean_data
    generate_documents_task >> [explore_data_task, clean_data_task]

    # Main processing branch
    clean_data_task >> extract_features_task
    extract_features_task >> validate_data_task

    # Fan-in: save_and_report depends on both extract_features and validate_data
    [extract_features_task, validate_data_task] >> save_and_report_task