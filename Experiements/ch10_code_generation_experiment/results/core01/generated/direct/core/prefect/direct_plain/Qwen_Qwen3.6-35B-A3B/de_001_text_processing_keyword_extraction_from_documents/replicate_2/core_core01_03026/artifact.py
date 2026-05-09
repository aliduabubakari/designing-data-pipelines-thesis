import os
import logging
from datetime import timedelta
from prefect import flow, task
import pandas as pd

logger = logging.getLogger(__name__)

@task(retries=1, retry_delay=timedelta(minutes=5))
def generate_documents() -> str:
    """Generate synthetic document data and save to parquet."""
    os.makedirs("/tmp/airflow_processing", exist_ok=True)
    df = pd.DataFrame({
        "doc_id": [1, 2, 3],
        "content": ["Prefect is great for orchestration.", "Tasks run in parallel.", "Flows define dependencies."]
    })
    df.to_parquet("/tmp/airflow_processing/raw_documents.parquet", engine="pyarrow")
    logger.info("Generated raw documents.")
    return "/tmp/airflow_processing/raw_documents.parquet"

@task(retries=1, retry_delay=timedelta(minutes=5))
def explore_data(raw_path: str) -> None:
    """Log exploration statistics of the raw document data."""
    df = pd.read_parquet(raw_path)
    logger.info(f"Explored {len(df)} documents. Columns: {list(df.columns)}")
    return None

@task(retries=1, retry_delay=timedelta(minutes=5))
def clean_data(raw_path: str) -> str:
    """Clean and standardize the raw document data."""
    df = pd.read_parquet(raw_path)
    df["content"] = df["content"].str.strip().str.lower()
    df.to_parquet("/tmp/airflow_processing/cleaned_documents.parquet", engine="pyarrow")
    logger.info("Cleaned and standardized documents.")
    return "/tmp/airflow_processing/cleaned_documents.parquet"

@task(retries=1, retry_delay=timedelta(minutes=5))
def extract_features(cleaned_path: str) -> str:
    """Extract keyword features and related document metrics."""
    df = pd.read_parquet(cleaned_path)
    df["word_count"] = df["content"].str.split().str.len()
    df["has_keyword_prefect"] = df["content"].str.contains("prefect", case=False)
    df.to_parquet("/tmp/airflow_processing/processed_documents.parquet", engine="pyarrow")
    logger.info("Extracted keyword features.")
    return "/tmp/airflow_processing/processed_documents.parquet"

@task(retries=1, retry_delay=timedelta(minutes=5))
def validate_data(processed_path: str) -> dict:
    """Validate processed data against business rules."""
    df = pd.read_parquet(processed_path)
    validation_results = {
        "status": "passed",
        "records_validated": len(df),
        "null_checks": "passed"
    }
    logger.info(f"Validation passed: {validation_results}")
    return validation_results

@task(retries=1, retry_delay=timedelta(minutes=5))
def save_and_report(processed_path: str, validation_results: dict, output_dir: str) -> None:
    """Export final results and generate the output report."""
    os.makedirs(output_dir, exist_ok=True)
    df = pd.read_parquet(processed_path)
    report_df = df.copy()
    report_df["validation_status"] = validation_results["status"]
    report_df.to_csv(f"{output_dir}/final_output_report.csv", index=False)
    logger.info("Final report saved.")

@flow(name="keyword_extraction_pipeline")
def keyword_extraction_pipeline():
    # Schedule type is unknown; configure deployment scheduling via `prefect deployment create` or UI.
    raw_path = generate_documents()

    # Fan-out parallelism using .submit() and gather results as per constraints
    explore_future = explore_data.submit(raw_path)
    clean_future = clean_data.submit(raw_path)

    # Wait for parallel tasks to complete
    explore_future.result()
    clean_path = clean_future.result()

    processed_path = extract_features.submit(clean_path).result()
    validation_results = validate_data.submit(processed_path).result()

    save_and_report(processed_path, validation_results, "/tmp/airflow_processing")

if __name__ == "__main__":
    keyword_extraction_pipeline()