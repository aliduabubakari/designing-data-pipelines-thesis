from prefect import flow, task
from prefect.tasks import task_input_hash
from datetime import timedelta
import pandas as pd
import numpy as np
import logging
from pathlib import Path
import tempfile

# Set up logging
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

PROCESSING_DIR = Path("/tmp/airflow_processing")
PROCESSING_DIR.mkdir(parents=True, exist_ok=True)

@task(retries=1, retry_delay_seconds=300, cache_key_fn=task_input_hash)
def generate_documents():
    """Generate synthetic document data."""
    logger.info("Generating synthetic documents...")
    
    # Create sample document data
    documents = []
    for i in range(100):
        doc = {
            'id': i,
            'title': f"Document {i}",
            'content': f"This is the content of document {i}. It contains various keywords and text for processing.",
            'category': np.random.choice(['technical', 'business', 'scientific'], p=[0.4, 0.3, 0.3]),
            'length': np.random.randint(100, 2000)
        }
        documents.append(doc)
    
    df = pd.DataFrame(documents)
    output_path = PROCESSING_DIR / "raw_documents.parquet"
    df.to_parquet(output_path)
    logger.info(f"Generated {len(documents)} documents and saved to {output_path}")
    
    return output_path

@task(retries=1, retry_delay_seconds=300)
def explore_data(raw_documents_path):
    """Log exploration statistics of the raw document data."""
    logger.info("Exploring raw document data...")
    
    df = pd.read_parquet(raw_documents_path)
    
    # Log basic statistics
    logger.info(f"Total documents: {len(df)}")
    logger.info(f"Categories: {df['category'].value_counts().to_dict()}")
    logger.info(f"Content length stats: min={df['length'].min()}, max={df['length'].max()}, mean={df['length'].mean():.2f}")
    
    return None

@task(retries=1, retry_delay_seconds=300, cache_key_fn=task_input_hash)
def clean_data(raw_documents_path):
    """Clean and standardize the raw document data."""
    logger.info("Cleaning document data...")
    
    df = pd.read_parquet(raw_documents_path)
    
    # Basic cleaning operations
    df['content'] = df['content'].str.lower().str.strip()
    df['title'] = df['title'].str.strip()
    
    # Remove any empty documents
    df = df[df['content'].str.len() > 0]
    
    output_path = PROCESSING_DIR / "cleaned_documents.parquet"
    df.to_parquet(output_path)
    logger.info(f"Cleaned {len(df)} documents and saved to {output_path}")
    
    return output_path

@task(retries=1, retry_delay_seconds=300, cache_key_fn=task_input_hash)
def extract_features(cleaned_documents_path):
    """Extract keyword features and related document metrics."""
    logger.info("Extracting features from cleaned documents...")
    
    df = pd.read_parquet(cleaned_documents_path)
    
    # Simple keyword extraction and feature engineering
    keywords = ['document', 'content', 'processing', 'technical', 'business', 'scientific']
    
    for keyword in keywords:
        df[f'contains_{keyword}'] = df['content'].str.contains(keyword).astype(int)
    
    # Additional metrics
    df['word_count'] = df['content'].str.split().str.len()
    df['unique_words'] = df['content'].apply(lambda x: len(set(x.split())))
    
    output_path = PROCESSING_DIR / "processed_documents.parquet"
    df.to_parquet(output_path)
    logger.info(f"Extracted features for {len(df)} documents and saved to {output_path}")
    
    return output_path

@task(retries=1, retry_delay_seconds=300)
def validate_data(processed_documents_path):
    """Validate processed data against business rules."""
    logger.info("Validating processed data...")
    
    df = pd.read_parquet(processed_documents_path)
    
    validation_results = {
        'total_documents': len(df),
        'documents_with_content': len(df[df['word_count'] > 0]),
        'avg_word_count': df['word_count'].mean(),
        'validation_passed': len(df) > 0 and df['word_count'].min() > 0,
        'issues_found': []
    }
    
    # Check for empty documents
    empty_docs = df[df['word_count'] == 0]
    if len(empty_docs) > 0:
        validation_results['issues_found'].append(f"Found {len(empty_docs)} empty documents")
        validation_results['validation_passed'] = False
    
    logger.info(f"Validation results: {validation_results}")
    return validation_results

@task
def save_and_report(processed_documents_path, validation_results):
    """Export final results and generate output report."""
    logger.info("Saving final results and generating report...")
    
    df = pd.read_parquet(processed_documents_path)
    
    # Save final CSV output
    timestamp = pd.Timestamp.now().strftime("%Y%m%d_%H%M%S")
    output_path = PROCESSING_DIR / f"final_output_{timestamp}.csv"
    df.to_csv(output_path, index=False)
    
    # Generate simple report
    report_content = f"""
    Keyword Extraction Pipeline Report
    =================================
    
    Generated on: {pd.Timestamp.now()}
    Total documents processed: {len(df)}
    Validation passed: {validation_results['validation_passed']}
    Average word count: {validation_results['avg_word_count']:.2f}
    
    Issues found: {len(validation_results['issues_found'])}
    {chr(10).join(validation_results['issues_found'])}
    """
    
    report_path = PROCESSING_DIR / f"report_{timestamp}.txt"
    with open(report_path, 'w') as f:
        f.write(report_content)
    
    logger.info(f"Final output saved to: {output_path}")
    logger.info(f"Report generated at: {report_path}")
    
    return output_path

@flow(name="keyword_extraction_pipeline")
def keyword_extraction_pipeline():
    """Main flow for keyword extraction pipeline."""
    logger.info("Starting keyword extraction pipeline...")
    
    # Generate documents
    raw_docs_path = generate_documents()
    
    # Parallel execution: exploration and cleaning
    explore_future = explore_data.submit(raw_docs_path)
    cleaned_docs_path = clean_data.submit(raw_docs_path)
    
    # Wait for both to complete
    explore_future.result()
    cleaned_docs_result = cleaned_docs_path.result()
    
    # Feature extraction
    processed_docs_path = extract_features.submit(cleaned_docs_result)
    
    # Parallel validation and reporting preparation
    processed_docs_result = processed_docs_path.result()
    validation_future = validate_data.submit(processed_docs_result)
    
    # Final reporting
    validation_results = validation_future.result()
    final_output = save_and_report.submit(processed_docs_result, validation_results)
    
    logger.info("Pipeline completed successfully")
    return final_output.result()

if __name__ == "__main__":
    # Schedule type and expression unknown - would be configured in deployment
    keyword_extraction_pipeline()