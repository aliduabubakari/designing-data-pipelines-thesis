from prefect import flow, task
from pathlib import Path
import pandas as pd
import time

# Processing directory
PROCESSING_DIR = Path("/tmp/airflow_processing")


@task(retries=1, retry_delay=300)
def generate_documents() -> Path:
    """Generate synthetic document data and save as parquet."""
    PROCESSING_DIR.mkdir(parents=True, exist_ok=True)
    output_path = PROCESSING_DIR / "raw_documents.parquet"
    
    # Generate synthetic data (example implementation)
    data = {
        "document_id": range(100),
        "text": [f"Sample document {i} with some text content." for i in range(100)],
        "author": [f"Author_{i%5}" for i in range(100)],
        "timestamp": pd.date_range("2023-01-01", periods=100, freq="H")
    }
    df = pd.DataFrame(data)
    df.to_parquet(output_path, index=False)
    return output_path


@task(retries=1, retry_delay=300)
def explore_data(raw_path: Path) -> None:
    """Log exploration statistics of the raw document data."""
    df = pd.read_parquet(raw_path)
    print(f"Raw dataset shape: {df.shape}")
    print(f"Columns: {df.columns.tolist()}")
    print(f"Sample data:\n{df.head()}")
    print(f"Missing values:\n{df.isnull().sum()}")
    # No output artifact - analytical-only branch


@task(retries=1, retry_delay=300)
def clean_data(raw_path: Path) -> Path:
    """Clean and standardize the raw document data."""
    output_path = PROCESSING_DIR / "cleaned_documents.parquet"
    df = pd.read_parquet(raw_path)
    
    # Basic cleaning operations
    df_clean = df.copy()
    df_clean["text"] = df_clean["text"].str.strip()
    df_clean["author"] = df_clean["author"].str.title()
    df_clean = df_clean.dropna(subset=["text", "author"])
    
    df_clean.to_parquet(output_path, index=False)
    return output_path


@task(retries=1, retry_delay=300)
def extract_features(cleaned_path: Path) -> Path:
    """Extract keyword features and document metrics from cleaned dataset."""
    output_path = PROCESSING_DIR / "processed_documents.parquet"
    df = pd.read_parquet(cleaned_path)
    
    # Feature engineering (example)
    df_processed = df.copy()
    df_processed["text_length"] = df_processed["text"].str.len()
    df_processed["word_count"] = df_processed["text"].str.split().str.len()
    df_processed["has_keyword_sample"] = df_processed["text"].str.contains("sample|document|content", case=False)
    
    df_processed.to_parquet(output_path, index=False)
    return output_path


@task(retries=1, retry_delay=300)
def validate_data(processed_path: Path) -> dict:
    """Validate processed data against business rules."""
    df = pd.read_parquet(processed_path)
    validation_results = {
        "total_records": len(df),
        "passed": True,
        "errors": []
    }
    
    # Business rule: All documents must have text_length > 0
    invalid_records = df[df["text_length"] <= 0]
    if len(invalid_records) > 0:
        validation_results["passed"] = False
        validation_results["errors"].append(f"Found {len(invalid_records)} records with text_length <= 0")
    
    # Business rule: word_count should be reasonable (1-1000)
    unreasonable = df[(df["word_count"] < 1) | (df["word_count"] > 1000)]
    if len(unreasonable) > 0:
        validation_results["passed"] = False
        validation_results["errors"].append(f"Found {len(unreasonable)} records with unreasonable word_count")
    
    print(f"Validation results: {validation_results}")
    return validation_results


@task(retries=1, retry_delay=300)
def save_and_report(processed_path: Path, validation_results: dict) -> Path:
    """Export final results and generate output report."""
    timestamp = time.strftime("%Y%m%d_%H%M%S")
    output_path = PROCESSING_DIR / f"final_output_{timestamp}.csv"
    
    df = pd.read_parquet(processed_path)
    
    # Add validation summary to report
    report = df.copy()
    report["validation_passed"] = validation_results["passed"]
    if not validation_results["passed"]:
        report["validation_errors"] = "; ".join(validation_results["errors"])
    
    report.to_csv(output_path, index=False)
    print(f"Final report saved to: {output_path}")
    print(f"Validation summary: {validation_results}")
    return output_path


@flow(name="keyword_extraction_pipeline")
def keyword_extraction_pipeline():
    """
    Keyword Extraction Pipeline:
    1. Generate synthetic documents
    2. Explore raw data (parallel branch)
    3. Clean and standardize data
    4. Extract keyword features
    5. Validate processed data
    6. Save final report
    
    Topology: fan_out_fan_in
    - Fan-out: generate_documents -> (explore_data, clean_data)
    - Fan-in: extract_features -> (validate_data, save_and_report) with validate_data feeding into save_and_report
    """
    # Step 1: Generate documents
    raw_path = generate_documents()
    
    # Step 2: Fan-out - explore and clean in parallel
    explore_future = explore_data.submit(raw_path)
    clean_future = clean_data.submit(raw_path)
    cleaned_path = clean_future.result()
    explore_future.result()  # Wait for exploration branch to complete
    
    # Step 3: Extract features (depends on clean_data)
    processed_path = extract_features(cleaned_path)
    
    # Step 4: Validate and save in sequence (validate feeds into save)
    validation_results = validate_data(processed_path)
    final_output = save_and_report(processed_path, validation_results)
    
    return final_output


if __name__ == "__main__":
    # Local execution
    keyword_extraction_pipeline()
    
    # Note: For production deployment with scheduling:
    # Deploy this flow to Prefect Cloud/Server and configure a schedule
    # Example schedule comment:
    # - Schedule type: could be cron, interval, or rrule
    # - Example cron: "0 2 * * *" (daily at 2 AM)
    # - Configure catchup/backfill settings in deployment