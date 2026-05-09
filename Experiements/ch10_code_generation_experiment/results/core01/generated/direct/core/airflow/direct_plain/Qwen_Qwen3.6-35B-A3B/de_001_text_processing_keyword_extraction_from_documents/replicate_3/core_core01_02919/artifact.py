from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime, timedelta
import os
import pandas as pd
import logging

logger = logging.getLogger(__name__)


def generate_documents(**kwargs):
    logger.info("Generating synthetic document data...")
    os.makedirs("/tmp/airflow_processing", exist_ok=True)
    df = pd.DataFrame({"doc_id": [1, 2], "text": ["sample doc 1", "sample doc 2"]})
    df.to_parquet("/tmp/airflow_processing/raw_documents.parquet")
    logger.info("Raw documents generated.")


def explore_data(**kwargs):
    logger.info("Exploring raw document data...")
    df = pd.read_parquet("/tmp/airflow_processing/raw_documents.parquet")
    logger.info(f"Explored {len(df)} documents.")


def clean_data(**kwargs):
    logger.info("Cleaning and standardizing raw document data...")
    df = pd.read_parquet("/tmp/airflow_processing/raw_documents.parquet")
    df["text"] = df["text"].str.strip().str.lower()
    df.to_parquet("/tmp/airflow_processing/cleaned_documents.parquet")
    logger.info("Cleaned documents saved.")


def extract_features(**kwargs):
    logger.info("Extracting keyword features...")
    df = pd.read_parquet("/tmp/airflow_processing/cleaned_documents.parquet")
    df["keywords"] = df["text"].apply(lambda x: x.split())
    df.to_parquet("/tmp/airflow_processing/processed_documents.parquet")
    logger.info("Processed documents saved.")


def validate_data(**kwargs):
    logger.info("Validating processed data...")
    df = pd.read_parquet("/tmp/airflow_processing/processed_documents.parquet")
    assert not df.empty, "Processed data is empty"
    logger.info("Validation passed.")


def save_and_report(**kwargs):
    logger.info("Saving final output and generating report...")
    df = pd.read_parquet("/tmp/airflow_processing/processed_documents.parquet")
    output_path = "/tmp/airflow_processing/final_output.csv"
    df.to_csv(output_path, index=False)
    logger.info(f"Final report saved to {output_path}")


with DAG(
    dag_id="keyword_extraction_pipeline",
    schedule_interval=None,
    catchup=False,
    default_args={
        "owner": "airflow",
        "retries": 1,
        "retry_delay": timedelta(minutes=5),
        "start_date": datetime(2023, 1, 1),
    },
    description="Keyword Extraction Pipeline",
    tags=["text_processing", "batch"],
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