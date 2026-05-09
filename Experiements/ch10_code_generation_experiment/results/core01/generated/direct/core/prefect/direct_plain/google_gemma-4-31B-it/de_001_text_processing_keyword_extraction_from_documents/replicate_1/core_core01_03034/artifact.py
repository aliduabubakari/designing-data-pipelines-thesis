import os
import pandas as pd
import numpy as np
from datetime import timedelta
from prefect import flow, task

# Constants for filesystem paths
BASE_DIR = "/tmp/airflow_processing"
RAW_DOCS_PATH = os.path.join(BASE_DIR, "raw_documents.parquet")
CLEANED_DOCS_PATH = os.path.join(BASE_DIR, "cleaned_documents.parquet")
PROCESSED_DOCS_PATH = os.path.join(BASE_DIR, "processed_documents.parquet")
FINAL_OUTPUT_PATH = os.path.join(BASE_DIR, "final_output_report.csv")

@task(retries=1, retry_delay_seconds=300)
def generate_documents():
    """Generate synthetic document data."""
    os.makedirs(BASE_DIR, exist_ok=True)
    data = {
        "doc_id": range(100),
        "text": [f"Synthetic document content for index {i} with keyword {np.random.choice(['AI', 'Cloud', 'Data'])}" for i in range(100)],
        "timestamp": pd.date_range(start="2023-01-01", periods=100)
    }
    df = pd.DataFrame(data)
    df.to_parquet(RAW_DOCS_PATH)
    return RAW_DOCS_PATH

@task(retries=1, retry_delay_seconds=300)
def explore_data(raw_path):
    """Log exploration statistics of the raw document data."""
    df = pd.read_parquet(raw_path)
    stats = {
        "row_count": len(df),
        "column_count": len(df.columns),
        "null_values": df.isnull().sum().sum()
    }
    print(f"Exploration Statistics: {stats}")
    return stats

@task(retries=1, retry_delay_seconds=300)
def clean_data(raw_path):
    """Clean and standardize the raw document data."""
    df = pd.read_parquet(raw_path)
    # Simple cleaning: lowercase text and strip whitespace
    df['text'] = df['text'].str.lower().str.strip()
    df.to_parquet(CLEANED_DOCS_PATH)
    return CLEANED_DOCS_PATH

@task(retries=1, retry_delay_seconds=300)
def extract_features(cleaned_path):
    """Extract keyword features and related document metrics from the cleaned dataset."""
    df = pd.read_parquet(cleaned_path)
    # Simple feature extraction: word count and keyword presence
    df['word_count'] = df['text'].apply(lambda x: len(x.split()))
    df['has_ai'] = df['text'].apply(lambda x: 1 if 'ai' in x else 0)
    df.to_parquet(PROCESSED_DOCS_PATH)
    return PROCESSED_DOCS_PATH

@task(retries=1, retry_delay_seconds=300)
def validate_data(processed_path):
    """Validate processed data against business rules."""
    df = pd.read_parquet(processed_path)
    # Validation: Ensure no negative word counts and no nulls in features
    is_valid = (df['word_count'] >= 0).all() and not df['has_ai'].isnull().any()
    validation_results = {"is_valid": is_valid, "record_count": len(df)}
    return validation_results

@task
def save_and_report(processed_path, validation_results):
    """Export final results and generate the output report."""
    if not validation_results.get("is_valid", False):
        raise ValueError("Data validation failed. Cannot generate report.")
    
    df = pd.read_parquet(processed_path)
    df.to_csv(FINAL_OUTPUT_PATH, index=False)
    print(f"Final report saved to {FINAL_OUTPUT_PATH}")
    return FINAL_OUTPUT_PATH

@flow(name="keyword_extraction_pipeline")
def keyword_extraction_pipeline():
    """
    Orchestration flow for Keyword Extraction Pipeline.
    Topology: Fan-out (Explore/Clean) -> Feature Extraction -> Fan-out (Validate/Save) -> Fan-in (Save)
    """
    # Entry point
    raw_docs = generate_documents()

    # Fan-out: Observational branch and Main processing branch
    # .submit() is used for parallelism
    explore_future = explore_data.submit(raw_docs)
    clean_future = clean_data.submit(raw_docs)

    # Main branch continues from clean_data
    cleaned_docs = clean_future.result()
    processed_docs = extract_features(cleaned_docs)

    # Fan-out: Validation and Reporting
    validate_future = validate_data.submit(processed_docs)
    
    # Wait for validation to complete before final reporting (Fan-in)
    validation_results = validate_future.result()
    save_and_report(processed_docs, validation_results)

    # Ensure exploration branch is also completed
    explore_future.result()

if __name__ == "__main__":
    # To schedule this flow, create a deployment:
    # prefect deployment build keyword_extraction_pipeline.py -n my-deployment -s "0 0 * * *"
    keyword_extraction_pipeline()