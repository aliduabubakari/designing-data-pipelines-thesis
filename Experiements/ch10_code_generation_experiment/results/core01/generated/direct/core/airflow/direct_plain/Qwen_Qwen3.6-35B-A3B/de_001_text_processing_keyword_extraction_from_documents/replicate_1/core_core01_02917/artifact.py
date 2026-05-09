import os
import logging
import pandas as pd
from datetime import timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.utils.dates import days_ago

logger = logging.getLogger(__name__)

default_args = {
    "owner": "airflow",
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
    "start_date": days_ago(1),
}

def generate_documents(**kwargs):
    logger.info("Generating synthetic document data...")
    os.makedirs("/tmp/airflow_processing", exist_ok=True)
    df = pd.DataFrame({
        "doc_id": range(100),
        "text": [f"Sample document {i} with keywords air flow data." for i in range(100)]
    })
    df.to_parquet("/tmp/airflow_processing/raw_documents.parquet", index=False)
    logger.info("Saved raw_documents.parquet")

def explore_data(**kwargs):
    logger.info("Exploring raw document data...")
    df = pd.read_parquet("/tmp/airflow_processing/raw_documents.parquet")
    logger.info(f"Explored {len(df)} documents. Sample:\n{df.head()}")

def clean_data(**kwargs):
    logger.info("Cleaning and standardizing raw document data...")
    df = pd.read_parquet("/tmp/airflow_processing/raw_documents.parquet")
    df["text"] = df["text"].str.lower().str.strip()
    df.to_parquet("/tmp/airflow_processing/cleaned_documents.parquet", index=False)
    logger.info("Saved cleaned_documents.parquet")

def extract_features(**kwargs):
    logger.info("Extracting keyword features...")
    df = pd.read_parquet("/tmp/airflow_processing/cleaned_documents.parquet")
    df["keywords"] = df["text"].apply(lambda x: [w for w in x.split() if w in ["air", "flow", "data"]])
    df.to_parquet("/tmp/airflow_processing/processed_documents.parquet", index=False)
    logger.info("Saved processed_documents.parquet")

def validate_data(**kwargs):
    logger.info("Validating processed data...")
    df = pd.read_parquet("/tmp/airflow_processing/processed_documents.parquet")
    valid_mask = df["keywords"].apply(lambda x: len(x) > 0)
    validation_results = {
        "total_records": len(df),
        "valid_records": int(valid_mask.sum()),
        "invalid_records": int((~valid_mask).sum())
    }
    logger.info(f"Validation results: {validation_results}")
    kwargs["ti"].xcom_push(key="validation_results", value=validation_results)
    return validation_results

def save_and_report(**kwargs):
    logger.info("Saving final results and generating report...")
    df = pd.read_parquet("/tmp/airflow_processing/processed_documents.parquet")
    validation_results = kwargs["ti"].xcom_pull(task_ids="validate_data", key="validation_results")
    logger.info(f"Applying validation results: {validation_results}")

    os.makedirs("/tmp/airflow_processing", exist_ok=True)
    df.to_csv("/tmp/airflow_processing/final_output_report.csv", index=False)
    logger.info("Saved final_output_report.csv")

with DAG(
    dag_id="keyword_extraction_pipeline",
    schedule_interval=None,
    catchup=False,
    default_args=default_args,
    description="Generate synthetic documents, clean them, extract keywords, validate, and report.",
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

    t_report = PythonOperator(
        task_id="save_and_report",
        python_callable=save_and_report,
    )

    t_generate >> [t_explore, t_clean]
    t_clean >> t_extract
    t_extract >> [t_validate, t_report]
    t_validate >> t_report