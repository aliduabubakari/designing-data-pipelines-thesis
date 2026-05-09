from prefect import flow, task
from datetime import timedelta
import pandas as pd
import os
import logging
from typing import Dict, Any

# Configure logging
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

# Constants
PROCESSING_DIR = "/tmp/airflow_processing"
RAW_DOCUMENTS_PATH = os.path.join(PROCESSING_DIR, "raw_documents.parquet")
CLEANED_DOCUMENTS_PATH = os.path.join(PROCESSING_DIR, "cleaned_documents.parquet")
PROCESSED_DOCUMENTS_PATH = os.path.join(PROCESSING_DIR, "processed_documents.parquet")
FINAL_OUTPUT_PATTERN = os.path.join(PROCESSING_DIR, "final_output_*.csv")

@task(retries=1, retry_delay=timedelta(minutes=5))
def generate_documents() -> str:
    """Generate synthetic document data."""
    logger.info("Generating synthetic document data...")
    
    # Ensure processing directory exists
    os.makedirs(PROCESSING_DIR, exist_ok=True)
    
    # Generate synthetic data
    documents = [
        {"id": i, "text": f"This is document {i} with some content.", "category": "sample"}
        for i in range(100)
    ]
    
    df = pd.DataFrame(documents)
    df.to_parquet(RAW_DOCUMENTS_PATH)
    
    logger.info(f"Generated {len(df)} documents and saved to {RAW_DOCUMENTS_PATH}")
    return RAW_DOCUMENTS_PATH

@task(retries=1, retry_delay=timedelta(minutes=5))
def explore_data(raw_documents_path: str) -> None:
    """Log exploration statistics of the raw document data."""
    logger.info("Exploring raw document data...")
    
    df = pd.read_parquet(raw_documents_path)
    
    # Log basic statistics
    logger.info(f"Dataset shape: {df.shape}")
    logger.info(f"Columns: {list(df.columns)}")
    logger.info(f"Data types:\n{df.dtypes}")
    logger.info(f"Missing values:\n{df.isnull().sum()}")
    logger.info(f"Sample data:\n{df.head()}")

@task(retries=1, retry_delay=timedelta(minutes=5))
def clean_data(raw_documents_path: str) -> str:
    """Clean and standardize the raw document data."""
    logger.info("Cleaning and standardizing document data...")
    
    df = pd.read_parquet(raw_documents_path)
    
    # Basic cleaning operations
    df['text'] = df['text'].str.strip().str.lower()
    df = df.drop_duplicates(subset=['text'])
    df = df.dropna()
    
    # Save cleaned data
    df.to_parquet(CLEANED_DOCUMENTS_PATH)
    
    logger.info(f"Cleaned {len(df)} documents and saved to {CLEANED_DOCUMENTS_PATH}")
    return CLEANED_DOCUMENTS_PATH

@task(retries=1, retry_delay=timedelta(minutes=5))
def extract_features(cleaned_documents_path: str) -> str:
    """Extract keyword features and related document metrics from the cleaned dataset."""
    logger.info("Extracting keyword features...")
    
    df = pd.read_parquet(cleaned_documents_path)
    
    # Extract basic features
    df['word_count'] = df['text'].apply(lambda x: len(x.split()))
    df['char_count'] = df['text'].apply(len)
    df['avg_word_length'] = df['text'].apply(lambda x: sum(len(word) for word in x.split()) / len(x.split()) if x.split() else 0)
    
    # Extract simple keywords (top 3 most common words per document)
    def extract_keywords(text):
        words = text.split()
        word_freq = {}
        for word in words:
            word_freq[word] = word_freq.get(word, 0) + 1
        top_words = sorted(word_freq.items(), key=lambda x: x[1], reverse=True)[:3]
        return [word for word, _ in top_words]
    
    df['keywords'] = df['text'].apply(extract_keywords)
    
    # Save processed data
    df.to_parquet(PROCESSED_DOCUMENTS_PATH)
    
    logger.info(f"Extracted features from {len(df)} documents and saved to {PROCESSED_DOCUMENTS_PATH}")
    return PROCESSED_DOCUMENTS_PATH

@task(retries=1, retry_delay=timedelta(minutes=5))
def validate_data(processed_documents_path: str) -> Dict[str, Any]:
    """Validate processed data against business rules."""
    logger.info("Validating processed data...")
    
    df = pd.read_parquet(processed_documents_path)
    
    validation_results = {
        "total_records": len(df),
        "validation_passed": True,
        "errors": []
    }
    
    # Business rule validations
    if df['word_count'].min() < 1:
        validation_results["validation_passed"] = False
        validation_results["errors"].append("Documents with zero words found")
    
    if df['char_count'].min() < 5:
        validation_results["validation_passed"] = False
        validation_results["errors"].append("Documents with less than 5 characters found")
    
    if df['keywords'].apply(len).min() < 1:
        validation_results["validation_passed"] = False
        validation_results["errors"].append("Documents without keywords found")
    
    logger.info(f"Validation completed. Passed: {validation_results['validation_passed']}")
    if validation_results["errors"]:
        logger.warning(f"Validation errors: {validation_results['errors']}")
    
    return validation_results

@task
def save_and_report(processed_documents_path: str, validation_results: Dict[str, Any]) -> str:
    """Export final results and generate the output report."""
    logger.info("Saving final results and generating report...")
    
    df = pd.read_parquet(processed_documents_path)
    
    # Create final output with validation status
    output_df = df.copy()
    output_df['validation_status'] = 'passed' if validation_results['validation_passed'] else 'failed'
    
    # Generate timestamped output file
    from datetime import datetime
    timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
    output_path = os.path.join(PROCESSING_DIR, f"final_output_{timestamp}.csv")
    
    # Save to CSV
    output_df.to_csv(output_path, index=False)
    
    # Log summary
    logger.info(f"Final report saved to {output_path}")
    logger.info(f"Summary: {validation_results['total_records']} records processed")
    logger.info(f"Validation status: {validation_results['validation_passed']}")
    
    return output_path

@flow(name="keyword_extraction_pipeline")
def keyword_extraction_pipeline():
    """
    Keyword Extraction Pipeline
    
    Generate synthetic documents, clean and standardize them, extract keyword features,
    validate the processed data, and produce a final report.
    
    # Deployment scheduling can be configured when deploying this flow
    """
    logger.info("Starting keyword extraction pipeline...")
    
    # Entry point: generate documents
    raw_documents_path = generate_documents.submit()
    
    # Fan out: explore data in parallel with cleaning
    explore_future = explore_data.submit(raw_documents_path)
    clean_future = clean_data.submit(raw_documents_path)
    
    # Wait for cleaning to complete before feature extraction
    cleaned_documents_path = clean_future.result()
    
    # Main processing branch
    processed_documents_path = extract_features.submit(cleaned_documents_path)
    
    # Fan in: validate and save/report in parallel
    validation_future = validate_data.submit(processed_documents_path)
    
    # Wait for both validation and exploration to complete
    validation_results = validation_future.result()
    explore_future.result()  # Just to ensure exploration completes
    
    # Final step: save and report
    final_output_path = save_and_report.submit(processed_documents_path, validation_results)
    
    logger.info(f"Pipeline completed successfully. Final output: {final_output_path.result()}")
    return final_output_path.result()

if __name__ == "__main__":
    keyword_extraction_pipeline()