from prefect import flow, task
from prefect.tasks import task_input_hash
from datetime import timedelta
import pandas as pd
import numpy as np
import logging
from pathlib import Path
from typing import Dict, Any

# Set up logging
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

PROCESSING_DIR = Path("/tmp/airflow_processing")
PROCESSING_DIR.mkdir(parents=True, exist_ok=True)

@task(retries=1, retry_delay=timedelta(minutes=5), cache_key_fn=task_input_hash)
def generate_documents():
    """Generate synthetic document data."""
    logger.info("Generating synthetic documents...")
    # Create sample data
    data = {
        'document_id': range(100),
        'text': [f"Sample document text {i} with some keywords." for i in range(100)],
        'category': np.random.choice(['A', 'B', 'C'], 100)
    }
    df = pd.DataFrame(data)
    output_path = PROCESSING_DIR / "raw_documents.parquet"
    df.to_parquet(output_path)
    logger.info(f"Generated {len(df)} documents saved to {output_path}")
    return output_path

@task(retries=1, retry_delay=timedelta(minutes=5))
def explore_data(raw_documents_path: Path):
    """Log exploration statistics of the raw document data."""
    logger.info("Exploring raw document data...")
    df = pd.read_parquet(raw_documents_path)
    
    logger.info(f"Raw data shape: {df.shape}")
    logger.info(f"Document categories: {df['category'].value_counts().to_dict()}")
    logger.info(f"Text length stats: {df['text'].str.len().describe().to_dict()}")
    
    return None

@task(retries=1, retry_delay=timedelta(minutes=5), cache_key_fn=task_input_hash)
def clean_data(raw_documents_path: Path):
    """Clean and standardize the raw document data."""
    logger.info("Cleaning document data...")
    df = pd.read_parquet(raw_documents_path)
    
    # Basic cleaning operations
    df['text'] = df['text'].str.lower().str.strip()
    df = df.dropna()
    
    output_path = PROCESSING_DIR / "cleaned_documents.parquet"
    df.to_parquet(output_path)
    logger.info(f"Cleaned {len(df)} documents saved to {output_path}")
    return output_path

@task(retries=1, retry_delay=timedelta(minutes=5), cache_key_fn=task_input_hash)
def extract_features(cleaned_documents_path: Path):
    """Extract keyword features and document metrics."""
    logger.info("Extracting features from cleaned documents...")
    df = pd.read_parquet(cleaned_documents_path)
    
    # Simple keyword extraction and metrics
    df['word_count'] = df['text'].str.split().str.len()
    df['char_count'] = df['text'].str.len()
    df['keyword_density'] = df['text'].str.count('keyword') / df['word_count']
    
    output_path = PROCESSING_DIR / "processed_documents.parquet"
    df.to_parquet(output_path)
    logger.info(f"Processed {len(df)} documents with features saved to {output_path}")
    return output_path

@task(retries=1, retry_delay=timedelta(minutes=5))
def validate_data(processed_documents_path: Path):
    """Validate processed data against business rules."""
    logger.info("Validating processed data...")
    df = pd.read_parquet(processed_documents_path)
    
    validation_results = {
        'total_documents': len(df),
        'valid_documents': len(df[df['word_count'] > 0]),
        'avg_word_count': df['word_count'].mean(),
        'validation_passed': len(df[df['word_count'] > 0]) == len(df)
    }
    
    logger.info(f"Validation results: {validation_results}")
    return validation_results

@task
def save_and_report(processed_documents_path: Path, validation_results: Dict[str, Any]):
    """Export final results and generate output report."""
    logger.info("Saving final results and generating report...")
    df = pd.read_parquet(processed_documents_path)
    
    # Save final output
    output_path = PROCESSING_DIR / "final_output_results.csv"
    df.to_csv(output_path, index=False)
    
    # Generate report
    report_content = f"""
    Keyword Extraction Pipeline Report
    =================================
    
    Validation Results:
    - Total Documents: {validation_results['total_documents']}
    - Valid Documents: {validation_results['valid_documents']}
    - Average Word Count: {validation_results['avg_word_count']:.2f}
    - Validation Status: {'PASSED' if validation_results['validation_passed'] else 'FAILED'}
    
    Output saved to: {output_path}
    """
    
    logger.info(report_content)
    return output_path

@flow(name="keyword_extraction_pipeline")
def keyword_extraction_pipeline():
    """Main flow for keyword extraction pipeline."""
    # Generate documents
    raw_docs_path = generate_documents()
    
    # Parallel execution: exploration and cleaning
    explore_future = explore_data.submit(raw_docs_path)
    cleaned_docs_path = clean_data(raw_docs_path)
    
    # Wait for exploration to complete (though it doesn't produce output)
    explore_future.result()
    
    # Feature extraction
    processed_docs_path = extract_features(cleaned_docs_path)
    
    # Validation and reporting
    validation_results = validate_data(processed_docs_path)
    final_output = save_and_report(processed_docs_path, validation_results)
    
    return final_output

if __name__ == "__main__":
    # Schedule type and expression unknown - would be configured in deployment
    keyword_extraction_pipeline()