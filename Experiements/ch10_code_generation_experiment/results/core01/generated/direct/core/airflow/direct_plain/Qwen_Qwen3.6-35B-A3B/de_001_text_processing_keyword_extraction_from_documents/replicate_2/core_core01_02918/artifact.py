import logging
from datetime import timedelta
from pathlib import Path

import pandas as pd
from airflow import DAG
from airflow.operators.python import PythonOperator

DEFAULT_ARGS = {
    "owner": "airflow",
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
}

RAW_PATH = Path("/tmp/airflow_processing/raw_documents.parquet")
CLEANED_PATH = Path("/tmp/airflow_processing/cleaned_documents.parquet")
PROCESSED_PATH = Path("/tmp/airflow_processing/processed_documents.parquet")
OUTPUT_DIR = Path("/tmp/airflow_processing")


def generate_documents(**context):
    logging.info("Generating synthetic document data...")
    OUTPUT_DIR.mkdir(parents=True, exist_ok=True)
    df = pd.DataFrame({
        "doc_id": range(1, 11),
        "content": [f"Sample document {i} for keyword extraction." for i in range(1, 11)]
    })
    df.to_parquet(RAW_PATH, index=False)
    logging.info(f"Saved raw documents to {RAW_PATH}")


def explore_data(**context):
    logging.info("Exploring raw document data...")
    if RAW_PATH.exists():
        df = pd.read_parquet(RAW_PATH)
        logging.info(f"Raw data shape: {df.shape}")
        logging.info(f"Sample content:\n{df['content'].head()}")
    else:
        logging.warning("Raw documents file not found.")


def clean_data(**context):
    logging.info("Cleaning and standardizing raw document data...")
    if RAW_PATH.exists():
        df = pd.read_parquet(RAW_PATH)
        df["content"] = df["content"].str.lower().str.strip()
        df.to_parquet(CLEANED_PATH, index=False)
        logging.info(f"Saved cleaned documents to {CLEANED_PATH}")
    else:
        logging.error("Raw documents file not found. Cannot clean.")


def extract_features(**context):
    logging.info("Extracting keyword features from cleaned data...")
    if CLEANED_PATH.exists():
        df = pd.read_parquet(CLEANED_PATH)
        df["word_count"] = df["content"].str.split().str.len()
        df["has_keyword"] = df["content"].str.contains("keyword|extraction|document", case=False)
        df.to_parquet(PROCESSED_PATH, index=False)
        logging.info(f"Saved processed documents to {PROCESSED_PATH}")
    else:
        logging.error("Cleaned documents file not found. Cannot extract features.")


def validate_data(**context):
    logging.info("Validating processed data against business rules...")
    if PROCESSED_PATH.exists():
        df = pd.read_parquet(PROCESSED_PATH)
        valid_mask = (df["word_count"] > 0) & (df["has_keyword"] == True)
        validation_results = df[valid_mask]
        logging.info(f"Validation passed for {len(validation_results)} documents.")
        logging.info(f"Validation results:\n{validation_results}")
    else:
        logging.error("Processed documents file not found. Cannot validate.")


def save_and_report(**context):
    logging.info("Exporting final results and generating report...")
    if PROCESSED_PATH.exists():
        df = pd.read_parquet(PROCESSED_PATH)
        output_file = OUTPUT_DIR / "final_output_report.csv"
        df.to_csv(output_file, index=False)
        logging.info(f"Final report saved to {output_file}")
    else:
        logging.error("Processed documents file not found. Cannot save report.")


with DAG(
    dag_id="keyword_extraction_pipeline",
    default_args=DEFAULT_ARGS,
    description="Generate synthetic documents, clean, extract keywords, validate, and report.",
    schedule_interval=None,
    catchup=False,
    tags=["text_processing", "batch", "keyword_extraction"],
) as dag:

    t_generate = PythonOperator(
        task_id="generate_documents",
        python_callable=generate_documents,
    )

    t_explore = PythonOperator(
        task_id="explore_data",
        python_callable=explore_data,
    )

    t_clean = PythonOperator(
        task_id="clean_data",
        python_callable=clean_data,
    )

    t_extract = PythonOperator(
        task_id="extract_features",
        python_callable=extract_features,
    )

    t_validate = PythonOperator(
        task_id="validate_data",
        python_callable=validate_data,
    )

    t_save = PythonOperator(
        task_id="save_and_report",
        python_callable=save_and_report,
    )

    t_generate >> [t_explore, t_clean]
    t_clean >> t_extract
    t_extract >> [t_validate, t_save]
    t_validate >> t_save