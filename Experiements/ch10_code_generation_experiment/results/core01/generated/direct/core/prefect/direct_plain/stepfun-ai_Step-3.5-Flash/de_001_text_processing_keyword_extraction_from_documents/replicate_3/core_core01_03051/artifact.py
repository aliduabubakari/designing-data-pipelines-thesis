from prefect import flow, task
import pandas as pd
import os
from datetime import datetime
import logging

# Set up logging
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

# Define processing directory
PROCESSING_DIR = "/tmp/airflow_processing"


@task(retries=1, retry_delay_seconds=300)
def generate_documents() -> str:
    """
    Generate synthetic document data and save as parquet.
    Returns path to raw_documents.parquet.
    """
    os.makedirs(PROCESSING_DIR, exist_ok=True)
    output_path = os.path.join(PROCESSING_DIR, "raw_documents.parquet")
    
    # Generate synthetic data
    data = {
        "document_id": range(1, 101),
        "text": [f"Sample document text {i} with some keywords." for i in range(1, 101)],
        "author": [f"Author_{i%10}" for i in range(1, 101)],
        "timestamp": [datetime.now() for _ in range(100)]
    }
    df = pd.DataFrame(data)
    df.to_parquet(output_path, index=False)
    
    logger.info(f"Generated {len(df)} documents at {output_path}")
    return output_path


@task(retries=1, retry_delay_seconds=300)
def explore_data(raw_path: str) -> None:
    """
    Log exploration statistics of the raw document data.
    """
    df = pd.read_parquet(raw_path)
    
    logger.info("=== Raw Data Exploration ===")
    logger.info(f"Shape: {df.shape}")
    logger.info(f"Columns: {df.columns.tolist()}")
    logger.info(f"Sample data:\n{df.head()}")
    logger.info(f"Missing values:\n{df.isnull().sum()}")
    logger.info(f"Data types:\n{df.dtypes}")


@task(retries=1, retry_delay_seconds=300)
def clean_data(raw_path: str) -> str:
    """
    Clean and standardize the raw document data.
    Returns path to cleaned_documents.parquet.
    """
    output_path = os.path.join(PROCESSING_DIR, "cleaned_documents.parquet")
    
    df = pd.read_parquet(raw_path)
    
    # Perform cleaning operations
    df_clean = df.copy()
    df_clean["text"] = df_clean["text"].str.lower().str.strip()
    df_clean["author"] = df_clean["author"].str.title().str.strip()
    df_clean = df_clean.dropna(subset=["text", "author"])
    df_clean = df_clean.drop_duplicates(subset=["document_id"])
    
    df_clean.to_parquet(output_path, index=False)
    
    logger.info(f"Cleaned data: {len(df_clean)} documents (removed {len(df) - len(df_clean)} rows)")
    return output_path


@task(retries=1, retry_delay_seconds=300)
def extract_features(cleaned_path: str) -> str:
    """
    Extract keyword features and related document metrics.
    Returns path to processed_documents.parquet.
    """
    output_path = os.path.join(PROCESSING_DIR, "processed_documents.parquet")
    
    df = pd.read_parquet(cleaned_path)
    
    # Simple keyword extraction (example: count words, extract sample keywords)
    df_processed = df.copy()
    df_processed["word_count"] = df_processed["text"].str.split().str.len()
    df_processed["keyword_sample"] = df_processed["text"].str.extract(r'(\w+)\s+document')
    df_processed["has_sample_keyword"] = df_processed["keyword_sample"].notna()
    df_processed["author_doc_count"] = df_processed.groupby("author")["document_id"].transform("count")
    
    df_processed.to_parquet(output_path, index=False)
    
    logger.info(f"Extracted features for {len(df_processed)} documents")
    return output_path


@task(retries=1, retry_delay_seconds=300)
def validate_data(processed_path: str) -> dict:
    """
    Validate processed data against business rules.
    Returns validation results dictionary.
    """
    df = pd.read_parquet(processed_path)
    
    validation_results = {
        "total_documents": len(df),
        "min_word_count": int(df["word_count"].min()),
        "max_word_count": int(df["word_count"].max()),
        "avg_word_count": float(df["word_count"].mean()),
        "documents_with_keywords": int(df["has_sample_keyword"].sum()),
        "unique_authors": int(df["author"].nunique()),
        "validation_timestamp": datetime.now().isoformat()
    }
    
    # Business rule checks
    checks = []
    if validation_results["total_documents"] < 10:
        checks.append("FAIL: Insufficient document count")
    if validation_results["min_word_count"] == 0:
        checks.append("FAIL: Documents with zero word count found")
    if validation_results["unique_authors"] < 2:
        checks.append("WARN: Less than 2 unique authors")
    
    validation_results["checks"] = checks
    validation_results["is_valid"] = len([c for c in checks if c.startswith("FAIL")]) == 0
    
    logger.info(f"Validation results: {validation_results}")
    return validation_results


@task
def save_and_report(processed_path: str, validation_results: dict) -> str:
    """
    Export final results and generate the output report.
    Returns path to final output CSV.
    """
    timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
    output_path = os.path.join(PROCESSING_DIR, f"final_output_{timestamp}.csv")
    
    df = pd.read_parquet(processed_path)
    
    # Merge validation summary into report
    report = df.copy()
    report["validation_status"] = validation_results["is_valid"]
    report["validation_checks"] = "; ".join(validation_results.get("checks", []))
    
    # Add validation metrics as columns (repeated for each row)
    for key, value in validation_results.items():
        if key not in ["checks", "is_valid", "validation_timestamp"]:
            report[f"val_{key}"] = value
    
    report.to_csv(output_path, index=False)
    
    logger.info(f"Final report generated: {output_path}")
    logger.info(f"Report contains {len(report)} rows with validation status: {validation_results['is_valid']}")
    return output_path


@flow(name="keyword_extraction_pipeline")
def keyword_extraction_pipeline():
    """
    Main pipeline flow: Generate documents, explore, clean, extract features, validate, and report.
    Topology: fan_out_fan_in with main cleaned-data branch and observational exploration branch.
    """
    # Step 1: Generate documents (entry point)
    raw_path = generate_documents()
    
    # Step 2: Explore data (observational branch - fan out)
    explore_data(raw_path)
    
    # Step 3: Clean data (main branch)
    cleaned_path = clean_data(raw_path)
    
    # Step 4: Extract features (depends on cleaned data)
    processed_path = extract_features(cleaned_path)
    
    # Step 5: Validate data (depends on processed data)
    validation_results = validate_data(processed_path)
    
    # Step 6: Save and report (fan-in: depends on both processed data and validation)
    final_output = save_and_report(processed_path, validation_results)
    
    return final_output


if __name__ == "__main__":
    # Note: Schedule type is unknown from the description.
    # For scheduling, you would deploy this flow with a schedule:
    #   prefect deployment build keyword_extraction_pipeline:keyword_extraction_pipeline -n "keyword-extraction" -q "default"
    #   prefect deployment apply keyword-extraction-deployment.yaml
    #   Then set schedule in the deployment or via UI/API.
    result = keyword_extraction_pipeline()
    print(f"Pipeline completed. Final output: {result}")