from datetime import timedelta
import os
import pandas as pd
from prefect import flow, task

# Constants
BASE_DIR = "/tmp/airflow_processing"
RAW_DOCS_PATH = os.path.join(BASE_DIR, "raw_documents.parquet")
CLEANED_DOCS_PATH = os.path.join(BASE_DIR, "cleaned_documents.parquet")
PROCESSED_DOCS_PATH = os.path.join(BASE_DIR, "processed_documents.parquet")
REPORT_PATH_PATTERN = os.path.join(BASE_DIR, "final_output_*.csv")

@task(retries=1, retry_delay=timedelta(minutes=5))
def generate_documents():
    """Generate synthetic document data."""
    os.makedirs(BASE_DIR, exist_ok=True)
    data = {
        "doc_id": [1, 2, 3],
        "text": ["Artificial intelligence is transformative.", "Data engineering is vital.", "Prefect simplifies orchestration."]
    }
    df = pd.DataFrame(data)
    df.to_parquet(RAW_DOCS_PATH)
    return RAW_DOCS_PATH

@task(retries=1, retry_delay=timedelta(minutes=5))
def explore_data(raw_docs_path: str):
    """Log exploration statistics of the raw document data."""
    df = pd.read_parquet(raw_docs_path)
    stats = df.describe(include='all').to_dict()
    print(f"Exploration Statistics: {stats}")
    return stats

@task(retries=1, retry_delay=timedelta(minutes=5))
def clean_data(raw_docs_path: str):
    """Clean and standardize the raw document data."""
    df = pd.read_parquet(raw_docs_path)
    # Simulate cleaning: lowercase text
    df['text'] = df['text'].str.lower()
    df.to_parquet(CLEANED_DOCS_PATH)
    return CLEANED_DOCS_PATH

@task(retries=1, retry_delay=timedelta(minutes=5))
def extract_features(cleaned_docs_path: str):
    """Extract keyword features and related document metrics."""
    df = pd.read_parquet(cleaned_docs_path)
    # Simulate feature extraction: word count
    df['word_count'] = df['text'].apply(lambda x: len(x.split()))
    df.to_parquet(PROCESSED_DOCS_PATH)
    return PROCESSED_DOCS_PATH

@task(retries=1, retry_delay=timedelta(minutes=5))
def validate_data(processed_docs_path: str):
    """Validate processed data against business rules."""
    df = pd.read_parquet(processed_docs_path)
    # Business rule: word_count must be > 0
    is_valid = (df['word_count'] > 0).all()
    validation_results = {"is_valid": is_valid, "row_count": len(df)}
    return validation_results

@task
def save_and_report(processed_docs_path: str, validation_results: dict):
    """Export final results and generate the output report."""
    df = pd.read_parquet(processed_docs_path)
    report_filename = os.path.join(BASE_DIR, "final_output_report.csv")
    df.to_csv(report_filename, index=False)
    print(f"Report generated: {report_filename}")
    print(f"Validation Status: {validation_results}")
    return report_filename

@flow(name="keyword_extraction_pipeline")
def keyword_extraction_pipeline():
    """
    Main orchestration flow for the Keyword Extraction Pipeline.
    Note: Deployment scheduling (e.g., Cron or Interval) should be configured 
    via the Prefect CLI or UI during deployment.
    """
    
    # 1. Entry Point
    raw_docs = generate_documents()

    # 2. Fan-out: Exploration branch and Cleaning branch
    # Exploration is analytical-only and does not block the main pipeline
    explore_future = explore_data.submit(raw_docs)
    
    # Main branch
    cleaned_docs = clean_data(raw_docs)

    # 3. Feature Extraction
    processed_docs = extract_features(cleaned_docs)

    # 4. Fan-out: Validation and Reporting (Reporting depends on both processed data and validation)
    # We use the processed_docs path for validation
    validation_results = validate_data(processed_docs)

    # 5. Fan-in: Save and Report
    # This step requires both the processed data and the validation results
    final_report = save_and_report(processed_docs, validation_results)

    # Ensure exploration is also completed (optional, for logging purposes)
    explore_future.wait()

if __name__ == "__main__":
    # Execution model: batch
    keyword_extraction_pipeline()