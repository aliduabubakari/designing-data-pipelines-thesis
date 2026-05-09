from datetime import timedelta
import os
import pandas as pd
from prefect import flow, task

# Constants
BASE_DIR = "/tmp/airflow_processing"
RAW_DOCS_PATH = os.path.join(BASE_DIR, "raw_documents.parquet")
CLEANED_DOCS_PATH = os.path.join(BASE_DIR, "cleaned_documents.parquet")
PROCESSED_DOCS_PATH = os.path.join(BASE_DIR, "processed_documents.parquet")
FINAL_REPORT_PATH = os.path.join(BASE_DIR, "final_output_report.csv")

@task(retries=1, retry_delay=timedelta(minutes=5))
def generate_documents():
    """Generate synthetic document data."""
    os.makedirs(BASE_DIR, exist_ok=True)
    data = {
        "doc_id": [1, 2, 3],
        "text": ["Hello world", "Prefect is great", "Data engineering is fun"],
        "timestamp": ["2023-01-01", "2023-01-02", "2023-01-03"]
    }
    df = pd.DataFrame(data)
    df.to_parquet(RAW_DOCS_PATH)
    print(f"Generated raw documents at {RAW_DOCS_PATH}")
    return RAW_DOCS_PATH

@task(retries=1, retry_delay=timedelta(minutes=5))
def explore_data(raw_docs_path: str):
    """Log exploration statistics of the raw document data."""
    df = pd.read_parquet(raw_docs_path)
    print("--- Data Exploration Statistics ---")
    print(df.describe())
    print(df.info())
    print("-----------------------------------")

@task(retries=1, retry_delay=timedelta(minutes=5))
def clean_data(raw_docs_path: str):
    """Clean and standardize the raw document data."""
    df = pd.read_parquet(raw_docs_path)
    # Simulate cleaning: uppercase text
    df["text"] = df["text"].str.upper()
    df.to_parquet(CLEANED_DOCS_PATH)
    print(f"Cleaned data saved to {CLEANED_DOCS_PATH}")
    return CLEANED_DOCS_PATH

@task(retries=1, retry_delay=timedelta(minutes=5))
def extract_features(cleaned_docs_path: str):
    """Extract keyword features and related document metrics."""
    df = pd.read_parquet(cleaned_docs_path)
    # Simulate feature extraction: word count
    df["word_count"] = df["text"].apply(lambda x: len(x.split()))
    df.to_parquet(PROCESSED_DOCS_PATH)
    print(f"Extracted features saved to {PROCESSED_DOCS_PATH}")
    return PROCESSED_DOCS_PATH

@task(retries=1, retry_delay=timedelta(minutes=5))
def validate_data(processed_docs_path: str):
    """Validate processed data against business rules."""
    df = pd.read_parquet(processed_docs_path)
    # Business rule: word_count must be > 0
    is_valid = (df["word_count"] > 0).all()
    validation_results = {
        "is_valid": is_valid,
        "total_rows": len(df),
        "status": "PASS" if is_valid else "FAIL"
    }
    print(f"Validation Results: {validation_results}")
    return validation_results

@task
def save_and_report(processed_docs_path: str, validation_results: dict):
    """Export final results and generate the output report."""
    df = pd.read_parquet(processed_docs_path)
    # Append validation status to the report
    df["validation_status"] = validation_results["status"]
    df.to_csv(FINAL_REPORT_PATH, index=False)
    print(f"Final report generated at {FINAL_REPORT_PATH}")
    return FINAL_REPORT_PATH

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
    # Exploration is an observational branch (analytical-only)
    explore_future = explore_data.submit(raw_docs)
    
    # Main branch
    cleaned_docs = clean_data(raw_docs)

    # 3. Feature Extraction (depends on cleaning)
    processed_docs = extract_features(cleaned_docs)

    # 4. Validation (depends on feature extraction)
    validation_results = validate_data(processed_docs)

    # 5. Fan-in: Save and Report (depends on both processed data and validation results)
    # We use the results from the tasks to ensure correct dependency ordering
    report = save_and_report(processed_docs, validation_results)

    # Ensure exploration is also complete before flow finishes
    explore_future.wait()
    
    return report

if __name__ == "__main__":
    # Execution model: batch
    keyword_extraction_pipeline()