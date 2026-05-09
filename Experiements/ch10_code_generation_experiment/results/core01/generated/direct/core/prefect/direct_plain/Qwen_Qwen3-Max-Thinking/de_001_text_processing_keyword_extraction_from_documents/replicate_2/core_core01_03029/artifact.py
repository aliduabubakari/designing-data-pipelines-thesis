from prefect import flow, task
from pathlib import Path
import pandas as pd
import time
import logging

# Set up logging
logger = logging.getLogger(__name__)

# Define base processing directory
PROCESSING_DIR = Path("/tmp/airflow_processing")
PROCESSING_DIR.mkdir(exist_ok=True)

@task(retries=1, retry_delay_seconds=300)
def generate_documents():
    """Generate synthetic document data and save to raw_documents.parquet."""
    # Simulate synthetic document generation
    data = pd.DataFrame({
        "doc_id": range(100),
        "content": [f"This is a synthetic document number {i} with some keywords." for i in range(100)]
    })
    output_path = PROCESSING_DIR / "raw_documents.parquet"
    data.to_parquet(output_path)
    return str(output_path)

@task(retries=1, retry_delay_seconds=300)
def explore_data(raw_path: str):
    """Log exploration statistics of the raw document data."""
    data = pd.read_parquet(raw_path)
    logger.info(f"Exploring raw data: {len(data)} documents loaded.")
    logger.info(f"Sample content: {data['content'].iloc[0] if not data.empty else 'N/A'}")

@task(retries=1, retry_delay_seconds=300)
def clean_data(raw_path: str):
    """Clean and standardize the raw document data."""
    data = pd.read_parquet(raw_path)
    # Simple cleaning: strip whitespace and lowercase
    data["content_clean"] = data["content"].str.strip().str.lower()
    output_path = PROCESSING_DIR / "cleaned_documents.parquet"
    data.to_parquet(output_path)
    return str(output_path)

@task(retries=1, retry_delay_seconds=300)
def extract_features(cleaned_path: str):
    """Extract keyword features and related document metrics."""
    data = pd.read_parquet(cleaned_path)
    # Simulate feature extraction: count words and extract first word as keyword
    data["word_count"] = data["content_clean"].str.split().str.len()
    data["keyword"] = data["content_clean"].str.split().str[0]
    output_path = PROCESSING_DIR / "processed_documents.parquet"
    data.to_parquet(output_path)
    return str(output_path)

@task(retries=1, retry_delay_seconds=300)
def validate_data(processed_path: str):
    """Validate processed data against business rules."""
    data = pd.read_parquet(processed_path)
    # Simple validation: ensure no null keywords and word_count > 0
    validation_results = {
        "null_keywords": data["keyword"].isnull().sum(),
        "zero_word_count": (data["word_count"] <= 0).sum(),
        "total_records": len(data)
    }
    logger.info(f"Validation results: {validation_results}")
    return validation_results

@task
def save_and_report(processed_path: str, validation_results: dict):
    """Export final results and generate the output report."""
    data = pd.read_parquet(processed_path)
    # Merge validation results into metadata
    report_data = data.copy()
    for key, value in validation_results.items():
        report_data[key] = value
    # Save with timestamp or static name as pattern is unspecified
    output_path = PROCESSING_DIR / "final_output_report.csv"
    report_data.to_csv(output_path, index=False)
    logger.info(f"Final report saved to {output_path}")

@flow(name="keyword_extraction_pipeline")
def keyword_extraction_pipeline():
    # Step 1: Generate documents
    raw_path = generate_documents()

    # Step 2: Parallel branches - explore raw data and clean data
    explore_data.submit(raw_path)
    cleaned_path = clean_data(raw_path)

    # Step 3: Extract features from cleaned data
    processed_path = extract_features(cleaned_path)

    # Step 4: Validate data and save report (fan-in)
    validation_results = validate_data(processed_path)
    save_and_report(processed_path, validation_results)

# For local execution
if __name__ == "__main__":
    keyword_extraction_pipeline()
    # Note: If scheduling is required, deploy this flow and configure a schedule via Prefect UI or CLI.