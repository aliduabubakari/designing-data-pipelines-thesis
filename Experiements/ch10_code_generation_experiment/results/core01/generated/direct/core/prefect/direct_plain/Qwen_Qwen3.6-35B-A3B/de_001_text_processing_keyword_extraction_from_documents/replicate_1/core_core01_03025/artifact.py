import os
import logging
from datetime import timedelta
from pathlib import Path
import pandas as pd
from prefect import flow, task

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

# Constants for filesystem paths
RAW_PATH = "/tmp/airflow_processing/raw_documents.parquet"
CLEANED_PATH = "/tmp/airflow_processing/cleaned_documents.parquet"
PROCESSED_PATH = "/tmp/airflow_processing/processed_documents.parquet"
OUTPUT_DIR = "/tmp/airflow_processing"


@task(retries=1, retry_delay_seconds=300)
def generate_documents() -> str:
    """Generate synthetic document data and save to parquet."""
    logger.info("Generating synthetic document data...")
    os.makedirs(OUTPUT_DIR, exist_ok=True)
    df = pd.DataFrame({
        "doc_id": range(1, 11),
        "content": [f"Sample document {i} with some keywords." for i in range(1, 11)]
    })
    df.to_parquet(RAW_PATH, index=False)
    logger.info(f"Raw documents saved to {RAW_PATH}")
    return RAW_PATH


@task(retries=1, retry_delay_seconds=300)
def explore_data(file_path: str):
    """Log exploration statistics of the raw document data."""
    logger.info(f"Exploring data at {file_path}...")
    df = pd.read_parquet(file_path)
    logger.info(f"Explored {len(df)} documents. Columns: {list(df.columns)}")
    # Analytical-only branch; no output file persisted


@task(retries=1, retry_delay_seconds=300)
def clean_data(file_path: str) -> str:
    """Clean and standardize the raw document data."""
    logger.info(f"Cleaning data from {file_path}...")
    df = pd.read_parquet(file_path)
    df["content"] = df["content"].str.strip().str.lower()
    df.to_parquet(CLEANED_PATH, index=False)
    logger.info(f"Cleaned documents saved to {CLEANED_PATH}")
    return CLEANED_PATH


@task(retries=1, retry_delay_seconds=300)
def extract_features(file_path: str) -> str:
    """Extract keyword features and related document metrics."""
    logger.info(f"Extracting features from {file_path}...")
    df = pd.read_parquet(file_path)
    df["word_count"] = df["content"].str.split().str.len()
    df.to_parquet(PROCESSED_PATH, index=False)
    logger.info(f"Processed documents saved to {PROCESSED_PATH}")
    return PROCESSED_PATH


@task(retries=1, retry_delay_seconds=300)
def validate_data(file_path: str) -> dict:
    """Validate processed data against business rules."""
    logger.info(f"Validating processed data at {file_path}...")
    df = pd.read_parquet(file_path)
    validation_results = {
        "total_docs": len(df),
        "valid_docs": len(df[df["word_count"] > 0]),
        "status": "passed"
    }
    logger.info(f"Validation results: {validation_results}")
    return validation_results


@task
def save_and_report(processed_file_path: str, validation_results: dict):
    """Export final results and generate the output report."""
    logger.info("Saving final report...")
    os.makedirs(OUTPUT_DIR, exist_ok=True)
    df = pd.read_parquet(processed_file_path)
    output_file = os.path.join(OUTPUT_DIR, "final_output_report.csv")
    df.to_csv(output_file, index=False)
    logger.info(f"Final report saved to {output_file}")
    logger.info(f"Validation results included: {validation_results}")


@flow(name="keyword_extraction_pipeline")
def run_pipeline():
    # Schedule type: unknown. For deployment scheduling, configure a cron or interval
    # expression in the Prefect deployment configuration (e.g., prefect deployment create ... --cron "0 2 * * *").
    
    raw_path = generate_documents()

    # Fan-out parallelism using .submit() as per constraints
    explore_future = explore_data.submit(raw_path)
    clean_future = clean_data.submit(raw_path)

    # Gather results to ensure both branches complete before proceeding
    results = [explore_future.result(), clean_future.result()]
    clean_path = results[1]

    processed_path = extract_features(clean_path)
    validation_results = validate_data(processed_path)
    save_and_report(processed_path, validation_results)


if __name__ == "__main__":
    run_pipeline()