import os
import pandas as pd
import logging
from datetime import timedelta
from prefect import flow, task
from prefect.tasks import task_input_hash

# Configure logging
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

# Constants
PROCESSING_DIR = "/tmp/airflow_processing"
RAW_DOCUMENTS_PATH = os.path.join(PROCESSING_DIR, "raw_documents.parquet")
CLEANED_DOCUMENTS_PATH = os.path.join(PROCESSING_DIR, "cleaned_documents.parquet")
PROCESSED_DOCUMENTS_PATH = os.path.join(PROCESSING_DIR, "processed_documents.parquet")
FINAL_OUTPUT_PATTERN = os.path.join(PROCESSING_DIR, "final_output_*.csv")

# Ensure processing directory exists
os.makedirs(PROCESSING_DIR, exist_ok=True)


@task(
    name="generate_documents",
    retries=1,
    retry_delay=timedelta(minutes=5),
    cache_key_fn=task_input_hash,
    cache_expiration=timedelta(hours=1)
)
def generate_documents() -> str:
    """Generate synthetic document data and save to parquet file."""
    logger.info("Generating synthetic document data...")
    
    # Generate sample documents
    documents = []
    for i in range(100):
        documents.append({
            "id": i,
            "title": f"Document Title {i}",
            "content": f"This is the content of document {i}. It contains various keywords and text.",
            "category": f"category_{i % 5}",
            "timestamp": pd.Timestamp.now() - pd.Timedelta(days=i)
        })
    
    df = pd.DataFrame(documents)
    df.to_parquet(RAW_DOCUMENTS_PATH, index=False)
    logger.info(f"Generated {len(df)} documents and saved to {RAW_DOCUMENTS_PATH}")
    
    return RAW_DOCUMENTS_PATH


@task(
    name="explore_data",
    retries=1,
    retry_delay=timedelta(minutes=5)
)
def explore_data(raw_documents_path: str) -> None:
    """Log exploration statistics of the raw document data."""
    logger.info("Exploring raw document data...")
    
    df = pd.read_parquet(raw_documents_path)
    
    # Log basic statistics
    logger.info(f"Total documents: {len(df)}")
    logger.info(f"Columns: {list(df.columns)}")
    logger.info(f"Categories distribution:\n{df['category'].value_counts()}")
    logger.info(f"Date range: {df['timestamp'].min()} to {df['timestamp'].max()}")
    logger.info(f"Average content length: {df['content'].str.len().mean():.2f}")
    
    # Log sample data
    logger.info("Sample document:")
    logger.info(df.head(1).to_dict())


@task(
    name="clean_data",
    retries=1,
    retry_delay=timedelta(minutes=5)
)
def clean_data(raw_documents_path: str) -> str:
    """Clean and standardize the raw document data."""
    logger.info("Cleaning and standardizing document data...")
    
    df = pd.read_parquet(raw_documents_path)
    
    # Clean text data
    df['title'] = df['title'].str.strip().str.lower()
    df['content'] = df['content'].str.strip().str.lower()
    
    # Remove duplicates
    initial_count = len(df)
    df = df.drop_duplicates(subset=['title', 'content'])
    logger.info(f"Removed {initial_count - len(df)} duplicate documents")
    
    # Handle missing values
    df = df.dropna()
    
    # Standardize category names
    df['category'] = df['category'].str.replace('_', ' ').str.title()
    
    # Add cleaned timestamp
    df['cleaned_timestamp'] = pd.Timestamp.now()
    
    df.to_parquet(CLEANED_DOCUMENTS_PATH, index=False)
    logger.info(f"Cleaned data saved to {CLEANED_DOCUMENTS_PATH}")
    
    return CLEANED_DOCUMENTS_PATH


@task(
    name="extract_features",
    retries=1,
    retry_delay=timedelta(minutes=5)
)
def extract_features(cleaned_documents_path: str) -> str:
    """Extract keyword features and related document metrics from the cleaned dataset."""
    logger.info("Extracting keyword features...")
    
    df = pd.read_parquet(cleaned_documents_path)
    
    # Extract basic text features
    df['word_count'] = df['content'].str.split().str.len()
    df['char_count'] = df['content'].str.len()
    df['avg_word_length'] = df['char_count'] / df['word_count']
    
    # Extract simple keywords (top words by frequency)
    all_words = ' '.join(df['content']).split()
    word_freq = pd.Series(all_words).value_counts()
    top_keywords = word_freq.head(10).index.tolist()
    
    # Add keyword flags
    for keyword in top_keywords:
        df[f'has_{keyword}'] = df['content'].str.contains(keyword, regex=False).astype(int)
    
    # Add feature extraction timestamp
    df['feature_timestamp'] = pd.Timestamp.now()
    
    df.to_parquet(PROCESSED_DOCUMENTS_PATH, index=False)
    logger.info(f"Feature extraction completed. Top keywords: {top_keywords}")
    logger.info(f"Processed data saved to {PROCESSED_DOCUMENTS_PATH}")
    
    return PROCESSED_DOCUMENTS_PATH


@task(
    name="validate_data",
    retries=1,
    retry_delay=timedelta(minutes=5)
)
def validate_data(processed_documents_path: str) -> dict:
    """Validate processed data against business rules."""
    logger.info("Validating processed data...")
    
    df = pd.read_parquet(processed_documents_path)
    
    validation_results = {
        "total_records": len(df),
        "validation_passed": True,
        "errors": []
    }
    
    # Validation rules
    if len(df) == 0:
        validation_results["validation_passed"] = False
        validation_results["errors"].append("No records found")
    
    # Check for required columns
    required_columns = ['id', 'title', 'content', 'word_count', 'char_count']
    missing_columns = [col for col in required_columns if col not in df.columns]
    if missing_columns:
        validation_results["validation_passed"] = False
        validation_results["errors"].append(f"Missing columns: {missing_columns}")
    
    # Check data quality
    if df['word_count'].min() <= 0:
        validation_results["validation_passed"] = False
        validation_results["errors"].append("Documents with zero word count found")
    
    # Check for empty content
    empty_content = df[df['content'].str.strip() == '']
    if not empty_content.empty:
        validation_results["validation_passed"] = False
        validation_results["errors"].append(f"Found {len(empty_content)} documents with empty content")
    
    logger.info(f"Validation completed. Status: {'PASSED' if validation_results['validation_passed'] else 'FAILED'}")
    if validation_results["errors"]:
        for error in validation_results["errors"]:
            logger.error(f"Validation error: {error}")
    
    return validation_results


@task(
    name="save_and_report"
)
def save_and_report(processed_documents_path: str, validation_results: dict) -> str:
    """Export final results and generate the output report."""
    logger.info("Generating final report...")
    
    df = pd.read_parquet(processed_documents_path)
    
    # Create summary statistics
    summary_stats = {
        "total_documents": len(df),
        "validation_status": "PASSED" if validation_results["validation_passed"] else "FAILED",
        "categories": df['category'].nunique(),
        "avg_word_count": df['word_count'].mean(),
        "avg_char_count": df['char_count'].mean(),
        "processing_timestamp": pd.Timestamp.now()
    }
    
    # Create final output CSV
    final_output_path = os.path.join(PROCESSING_DIR, f"final_output_{pd.Timestamp.now().strftime('%Y%m%d_%H%M%S')}.csv")
    
    # Prepare final report data
    report_data = []
    for _, row in df.iterrows():
        report_data.append({
            "document_id": row['id'],
            "title": row['title'],
            "category": row['category'],
            "word_count": row['word_count'],
            "char_count": row['char_count'],
            "validation_passed": validation_results["validation_passed"]
        })
    
    report_df = pd.DataFrame(report_data)
    report_df.to_csv(final_output_path, index=False)
    
    # Log summary
    logger.info("Final Report Summary:")
    for key, value in summary_stats.items():
        logger.info(f"  {key}: {value}")
    
    logger.info(f"Final report saved to {final_output_path}")
    
    return final_output_path


@flow(
    name="keyword_extraction_pipeline",
    description="Generate synthetic documents, clean and standardize them, extract keyword features, validate the processed data, and produce a final report."
)
def keyword_extraction_pipeline():
    """Main pipeline for keyword extraction from documents."""
    logger.info("Starting keyword extraction pipeline...")
    
    # Generate documents (entry point)
    raw_documents_path = generate_documents.submit()
    
    # Fan out: explore data in parallel with cleaning
    explore_future = explore_data.submit(raw_documents_path)
    clean_future = clean_data.submit(raw_documents_path)
    
    # Wait for cleaning to complete before feature extraction
    cleaned_documents_path = clean_future
    
    # Extract features
    processed_documents_path = extract_features.submit(cleaned_documents_path)
    
    # Fan out: validate data in parallel with preparing save_and_report
    validate_future = validate_data.submit(processed_documents_path)
    
    # Save and report (depends on both validation and processed data)
    final_output_path = save_and_report.submit(
        processed_documents_path,
        validate_future
    )
    
    # Wait for all tasks to complete
    explore_future.wait()
    final_output_path.wait()
    
    logger.info("Keyword extraction pipeline completed successfully!")
    return final_output_path.result()


if __name__ == "__main__":
    # For deployment scheduling, configure this flow with a schedule in Prefect Cloud/Server
    keyword_extraction_pipeline()