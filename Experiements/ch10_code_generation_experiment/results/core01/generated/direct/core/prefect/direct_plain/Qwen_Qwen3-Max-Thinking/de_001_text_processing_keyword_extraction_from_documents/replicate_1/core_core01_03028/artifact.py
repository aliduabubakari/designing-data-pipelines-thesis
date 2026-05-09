from prefect import flow, task
from pathlib import Path
import pandas as pd
import time
import logging

# Set up logging
logger = logging.getLogger(__name__)

PROCESSING_DIR = Path("/tmp/airflow_processing")
PROCESSING_DIR.mkdir(exist_ok=True)

@task(retries=1, retry_delay_seconds=300)
def generate_documents():
    """Generate synthetic document data and save to raw_documents.parquet."""
    # Simulate synthetic data generation
    data = pd.DataFrame({
        "doc_id": range(100),
        "text": [f"This is document number {i} with some sample text." for i in range(100)]
    })
    output_path = PROCESSING_DIR / "raw_documents.parquet"
    data.to_parquet(output_path)
    return str(output_path)

@task(retries=1, retry_delay_seconds=300)
def explore_data(raw_path: str):
    """Log exploration statistics of the raw document data."""
    df = pd.read_parquet(raw_path)
    logger.info(f"Exploring raw data: {df.shape[0]} rows, {df.shape[1]} columns")
    logger.info(f"Sample text: {df['text'].iloc[0] if not df.empty else 'N/A'}")

@task(retries=1, retry_delay_seconds=300)
def clean_data(raw_path: str):
    """Clean and standardize the raw document data."""
    df = pd.read_parquet(raw_path)
    # Simple cleaning: lowercase text
    df["text_clean"] = df["text"].str.lower()
    output_path = PROCESSING_DIR / "cleaned_documents.parquet"
    df.to_parquet(output_path)
    return str(output_path)

@task(retries=1, retry_delay_seconds=300)
def extract_features(cleaned_path: str):
    """Extract keyword features and related document metrics."""
    df = pd.read_parquet(cleaned_path)
    # Simulate feature extraction: count words
    df["word_count"] = df["text_clean"].str.split().str.len()
    # Add dummy keywords
    df["keywords"] = df["text_clean"].str.extract(r'(\w+)')[0]  # first word as keyword
    output_path = PROCESSING_DIR / "processed_documents.parquet"
    df.to_parquet(output_path)
    return str(output_path)

@task(retries=1, retry_delay_seconds=300)
def validate_data(processed_path: str):
    """Validate processed data against business rules."""
    df = pd.read_parquet(processed_path)
    validation_results = {
        "total_records": len(df),
        "valid_records": len(df[df["word_count"] > 0]),
        "is_valid": len(df[df["word_count"] <= 0]) == 0
    }
    logger.info(f"Validation results: {validation_results}")
    return validation_results

@task
def save_and_report(processed_path: str, validation_results: dict):
    """Export final results and generate the output report."""
    df = pd.read_parquet(processed_path)
    # Merge validation results into report
    report_data = df.copy()
    report_data["validation_passed"] = validation_results["is_valid"]
    timestamp = int(time.time())
    output_path = PROCESSING_DIR / f"final_output_{timestamp}.csv"
    report_data.to_csv(output_path, index=False)
    logger.info(f"Final report saved to {output_path}")

@flow(name="keyword_extraction_pipeline")
def keyword_extraction_pipeline():
    # Step 1: Generate documents
    raw_path = generate_documents()

    # Step 2: Parallel exploration and cleaning
    explore_data.submit(raw_path)
    cleaned_path = clean_data(raw_path)

    # Step 3: Feature extraction
    processed_path = extract_features(cleaned_path)

    # Step 4: Validation and final reporting
    validation_results = validate_data(processed_path)
    save_and_report(processed_path, validation_results)

# For local execution
if __name__ == "__main__":
    keyword_extraction_pipeline()

# Note: To schedule this flow, deploy it with a schedule using Prefect Cloud/Server.
# Example: `prefect deployment build ... --cron "0 0 * * *"` for daily runs.