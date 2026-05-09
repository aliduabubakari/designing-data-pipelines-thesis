from prefect import flow, task
import pandas as pd
import os
import time
from datetime import timedelta

# Define base processing directory
PROCESSING_DIR = "/tmp/airflow_processing"
os.makedirs(PROCESSING_DIR, exist_ok=True)

@task(retries=1, retry_delay_seconds=300)
def generate_documents():
    """Generate synthetic document data and save as raw_documents.parquet."""
    # Simulate synthetic document generation
    data = pd.DataFrame({
        "doc_id": range(100),
        "text": [f"This is a sample document number {i} with some keywords." for i in range(100)]
    })
    output_path = os.path.join(PROCESSING_DIR, "raw_documents.parquet")
    data.to_parquet(output_path)
    return output_path

@task(retries=1, retry_delay_seconds=300)
def explore_data(raw_path: str):
    """Log exploration statistics of the raw document data."""
    df = pd.read_parquet(raw_path)
    print(f"Exploring raw data: {len(df)} documents loaded.")

@task(retries=1, retry_delay_seconds=300)
def clean_data(raw_path: str):
    """Clean and standardize the raw document data."""
    df = pd.read_parquet(raw_path)
    # Simple cleaning: lowercase text
    df["text_clean"] = df["text"].str.lower()
    output_path = os.path.join(PROCESSING_DIR, "cleaned_documents.parquet")
    df.to_parquet(output_path)
    return output_path

@task(retries=1, retry_delay_seconds=300)
def extract_features(cleaned_path: str):
    """Extract keyword features and related document metrics."""
    df = pd.read_parquet(cleaned_path)
    # Simulate feature extraction: count words
    df["word_count"] = df["text_clean"].str.split().str.len()
    df["keywords"] = df["text_clean"].str.findall(r"\b\w{5,}\b").str.join(", ")
    output_path = os.path.join(PROCESSING_DIR, "processed_documents.parquet")
    df.to_parquet(output_path)
    return output_path

@task(retries=1, retry_delay_seconds=300)
def validate_data(processed_path: str):
    """Validate processed data against business rules."""
    df = pd.read_parquet(processed_path)
    # Simple validation: ensure no negative word counts
    validation_results = {
        "total_records": len(df),
        "valid_records": len(df[df["word_count"] >= 0]),
        "is_valid": len(df[df["word_count"] < 0]) == 0
    }
    return validation_results

@task
def save_and_report(processed_path: str, validation_results: dict):
    """Export final results and generate the output report."""
    df = pd.read_parquet(processed_path)
    report_data = df[["doc_id", "keywords", "word_count"]].copy()
    report_data["validation_passed"] = validation_results["is_valid"]
    timestamp = int(time.time())
    output_path = os.path.join(PROCESSING_DIR, f"final_output_{timestamp}.csv")
    report_data.to_csv(output_path, index=False)
    print(f"Final report saved to {output_path}")

@flow
def keyword_extraction_pipeline():
    """Main flow for keyword extraction pipeline."""
    raw_path = generate_documents()
    
    # Fan-out: explore_data runs in parallel with clean_data
    explore_data.submit(raw_path)
    cleaned_path = clean_data(raw_path)
    
    processed_path = extract_features(cleaned_path)
    
    # Fan-out: validate_data and save_and_report (but save_and_report waits for validation)
    validation_results = validate_data(processed_path)
    
    save_and_report(processed_path, validation_results)

# Note: If scheduling is required, deploy this flow with a schedule via Prefect Cloud/Server.
# Example: `prefect deployment build ... --cron "0 0 * * *"` for daily runs.

if __name__ == "__main__":
    keyword_extraction_pipeline()