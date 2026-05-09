from prefect import flow, task
import pandas as pd
import os
from datetime import timedelta
import logging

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
def generate_documents():
    """Generate synthetic document data."""
    logger.info("Generating synthetic document data...")
    
    # Ensure processing directory exists
    os.makedirs(PROCESSING_DIR, exist_ok=True)
    
    # Generate synthetic data
    data = {
        'document_id': range(100),
        'text': [
            f"This is sample document {i} with various keywords like machine learning, data science, and artificial intelligence."
            for i in range(100)
        ],
        'category': ['tech', 'science', 'business'] * 34 + ['tech']
    }
    
    df = pd.DataFrame(data)
    df.to_parquet(RAW_DOCUMENTS_PATH, index=False)
    
    logger.info(f"Generated {len(df)} documents and saved to {RAW_DOCUMENTS_PATH}")
    return RAW_DOCUMENTS_PATH

@task(retries=1, retry_delay=timedelta(minutes=5))
def explore_data(raw_documents_path: str):
    """Log exploration statistics of the raw document data."""
    logger.info("Exploring raw document data...")
    
    df = pd.read_parquet(raw_documents_path)
    
    # Log exploration statistics
    logger.info(f"Dataset shape: {df.shape}")
    logger.info(f"Columns: {list(df.columns)}")
    logger.info(f"Category distribution:\n{df['category'].value_counts()}")
    logger.info(f"Average text length: {df['text'].str.len().mean():.2f}")
    logger.info(f"Missing values:\n{df.isnull().sum()}")

@task(retries=1, retry_delay=timedelta(minutes=5))
def clean_data(raw_documents_path: str):
    """Clean and standardize the raw document data."""
    logger.info("Cleaning and standardizing document data...")
    
    df = pd.read_parquet(raw_documents_path)
    
    # Clean text data
    df['text'] = df['text'].str.lower().str.strip()
    df['text'] = df['text'].str.replace(r'\s+', ' ', regex=True)
    
    # Remove any documents with empty text after cleaning
    df = df[df['text'].str.len() > 0].reset_index(drop=True)
    
    # Save cleaned data
    df.to_parquet(CLEANED_DOCUMENTS_PATH, index=False)
    
    logger.info(f"Cleaned {len(df)} documents and saved to {CLEANED_DOCUMENTS_PATH}")
    return CLEANED_DOCUMENTS_PATH

@task(retries=1, retry_delay=timedelta(minutes=5))
def extract_features(cleaned_documents_path: str):
    """Extract keyword features and related document metrics from the cleaned dataset."""
    logger.info("Extracting keyword features...")
    
    df = pd.read_parquet(cleaned_documents_path)
    
    # Simple keyword extraction (in real implementation, use NLP libraries)
    keywords = ['machine learning', 'data science', 'artificial intelligence', 'tech', 'science', 'business']
    
    # Create binary features for each keyword
    for keyword in keywords:
        df[f'has_{keyword.replace(" ", "_")}'] = df['text'].str.contains(keyword, case=False).astype(int)
    
    # Add document metrics
    df['word_count'] = df['text'].str.split().str.len()
    df['char_count'] = df['text'].str.len()
    
    # Save processed data
    df.to_parquet(PROCESSED_DOCUMENTS_PATH, index=False)
    
    logger.info(f"Extracted features from {len(df)} documents and saved to {PROCESSED_DOCUMENTS_PATH}")
    return PROCESSED_DOCUMENTS_PATH

@task(retries=1, retry_delay=timedelta(minutes=5))
def validate_data(processed_documents_path: str):
    """Validate processed data against business rules."""
    logger.info("Validating processed data...")
    
    df = pd.read_parquet(processed_documents_path)
    
    validation_results = {
        'total_documents': len(df),
        'documents_with_keywords': 0,
        'average_word_count': 0,
        'validation_passed': True,
        'errors': []
    }
    
    # Check for documents with keywords
    keyword_cols = [col for col in df.columns if col.startswith('has_')]
    df['has_any_keyword'] = df[keyword_cols].any(axis=1)
    validation_results['documents_with_keywords'] = df['has_any_keyword'].sum()
    
    # Calculate average word count
    validation_results['average_word_count'] = df['word_count'].mean()
    
    # Business rule validations
    if validation_results['documents_with_keywords'] < len(df) * 0.5:
        validation_results['validation_passed'] = False
        validation_results['errors'].append("Less than 50% of documents contain keywords")
    
    if validation_results['average_word_count'] < 5:
        validation_results['validation_passed'] = False
        validation_results['errors'].append("Average word count is too low")
    
    logger.info(f"Validation results: {validation_results}")
    return validation_results

@task
def save_and_report(processed_documents_path: str, validation_results: dict):
    """Export final results and generate the output report."""
    logger.info("Saving final results and generating report...")
    
    df = pd.read_parquet(processed_documents_path)
    
    # Create summary report
    report_data = {
        'metric': ['total_documents', 'documents_with_keywords', 'average_word_count', 'validation_passed'],
        'value': [
            validation_results['total_documents'],
            validation_results['documents_with_keywords'],
            round(validation_results['average_word_count'], 2),
            validation_results['validation_passed']
        ]
    }
    
    report_df = pd.DataFrame(report_data)
    
    # Save final output with timestamp
    from datetime import datetime
    timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
    final_output_path = os.path.join(PROCESSING_DIR, f"final_output_{timestamp}.csv")
    
    # Combine processed data with validation summary
    final_output = pd.concat([df, report_df], ignore_index=True)
    final_output.to_csv(final_output_path, index=False)
    
    logger.info(f"Final report saved to {final_output_path}")
    return final_output_path

@flow(name="keyword_extraction_pipeline")
def keyword_extraction_pipeline():
    """Keyword Extraction Pipeline - Generate synthetic documents, clean and standardize them, 
    extract keyword features, validate the processed data, and produce a final report."""
    
    # Entry point: Generate documents
    raw_path = generate_documents.submit()
    
    # Fan out: Explore data (observational branch) and Clean data (main branch)
    explore_future = explore_data.submit(raw_path)
    clean_future = clean_data.submit(raw_path)
    
    # Main flow continues from clean_data
    processed_path = extract_features.submit(clean_future)
    
    # Fan in: Validate and Save/Report both depend on extract_features
    validation_future = validate_data.submit(processed_path)
    save_future = save_and_report.submit(processed_path, validation_future)
    
    # Wait for all tasks to complete
    explore_future.wait()
    save_future.wait()
    
    logger.info("Keyword extraction pipeline completed successfully")

if __name__ == "__main__":
    # For deployment scheduling, configure this flow in Prefect Cloud/Server with desired schedule
    keyword_extraction_pipeline()