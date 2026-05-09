from prefect import flow, task
from prefect.tasks import task_inputs
import pandas as pd
import numpy as np
import logging
from pathlib import Path
from typing import Dict, Any
import tempfile
import os

# Configure logging
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

@task(retries=1, retry_delay_seconds=300)
def generate_documents():
    """Generate synthetic document data."""
    logger.info("Generating synthetic documents...")
    
    # Create temporary directory if it doesn't exist
    processing_dir = Path("/tmp/airflow_processing")
    processing_dir.mkdir(parents=True, exist_ok=True)
    
    # Generate sample data
    num_documents = 100
    documents = []
    for i in range(num_documents):
        doc = {
            'id': i,
            'text': f"This is sample document {i} with some keywords like data, processing, and analysis.",
            'category': np.random.choice(['report', 'article', 'memo'], p=[0.4, 0.4, 0.2]),
            'length': np.random.randint(100, 1000)
        }
        documents.append(doc)
    
    df = pd.DataFrame(documents)
    output_path = processing_dir / "raw_documents.parquet"
    df.to_parquet(output_path)
    logger.info(f"Generated {num_documents} documents and saved to {output_path}")
    
    return output_path

@task(retries=1, retry_delay_seconds=300)
def explore_data(raw_documents_path: Path):
    """Log exploration statistics of the raw document data."""
    logger.info("Exploring raw document data...")
    
    df = pd.read_parquet(raw_documents_path)
    
    # Log basic statistics
    logger.info(f"Total documents: {len(df)}")
    logger.info(f"Categories distribution:\n{df['category'].value_counts()}")
    logger.info(f"Text length statistics:\n{df['length'].describe()}")
    
    # Sample some document texts
    logger.info("Sample document texts:")
    for i, text in enumerate(df['text'].head(3)):
        logger.info(f"Document {i}: {text[:100]}...")

@task(retries=1, retry_delay_seconds=300)
def clean_data(raw_documents_path: Path):
    """Clean and standardize the raw document data."""
    logger.info("Cleaning document data...")
    
    df = pd.read_parquet(raw_documents_path)
    
    # Basic cleaning operations
    df['text'] = df['text'].str.lower().str.strip()
    df['category'] = df['category'].str.lower().str.strip()
    
    # Remove empty documents
    df = df[df['text'].str.len() > 0]
    
    # Save cleaned data
    output_path = Path("/tmp/airflow_processing/cleaned_documents.parquet")
    df.to_parquet(output_path)
    logger.info(f"Cleaned data saved to {output_path}")
    
    return output_path

@task(retries=1, retry_delay_seconds=300)
def extract_features(cleaned_documents_path: Path):
    """Extract keyword features and document metrics."""
    logger.info("Extracting features from cleaned documents...")
    
    df = pd.read_parquet(cleaned_documents_path)
    
    # Simple keyword extraction (example implementation)
    keywords = ['data', 'processing', 'analysis', 'report', 'document']
    
    def extract_keyword_features(text):
        features = {}
        for keyword in keywords:
            features[f'contains_{keyword}'] = int(keyword in text.lower())
        return features
    
    # Apply feature extraction
    keyword_features = df['text'].apply(extract_keyword_features).apply(pd.Series)
    df = pd.concat([df, keyword_features], axis=1)
    
    # Add document metrics
    df['word_count'] = df['text'].str.split().str.len()
    df['char_count'] = df['text'].str.len()
    
    # Save processed data
    output_path = Path("/tmp/airflow_processing/processed_documents.parquet")
    df.to_parquet(output_path)
    logger.info(f"Feature extraction completed. Saved to {output_path}")
    
    return output_path

@task(retries=1, retry_delay_seconds=300)
def validate_data(processed_documents_path: Path):
    """Validate processed data against business rules."""
    logger.info("Validating processed data...")
    
    df = pd.read_parquet(processed_documents_path)
    
    validation_results = {
        'total_documents': len(df),
        'valid_documents': len(df),
        'validation_checks': {}
    }
    
    # Basic validation rules
    validation_results['validation_checks']['non_empty_text'] = {
        'passed': df['text'].str.len().min() > 0,
        'message': 'All documents must have non-empty text'
    }
    
    validation_results['validation_checks']['valid_categories'] = {
        'passed': df['category'].isin(['report', 'article', 'memo']).all(),
        'message': 'All documents must have valid categories'
    }
    
    validation_results['validation_checks']['reasonable_length'] = {
        'passed': df['length'].between(10, 10000).all(),
        'message': 'Document lengths must be reasonable'
    }
    
    # Overall validation status
    all_passed = all(check['passed'] for check in validation_results['validation_checks'].values())
    validation_results['overall_valid'] = all_passed
    
    logger.info(f"Validation completed. Overall valid: {all_passed}")
    
    return validation_results

@task
def save_and_report(processed_documents_path: Path, validation_results: Dict[str, Any]):
    """Export final results and generate output report."""
    logger.info("Saving final results and generating report...")
    
    df = pd.read_parquet(processed_documents_path)
    
    # Save final CSV output
    output_pattern = Path("/tmp/airflow_processing/final_output_*.csv")
    timestamp = pd.Timestamp.now().strftime("%Y%m%d_%H%M%S")
    output_path = Path(f"/tmp/airflow_processing/final_output_{timestamp}.csv")
    
    df.to_csv(output_path, index=False)
    logger.info(f"Final output saved to {output_path}")
    
    # Generate report summary
    report_summary = {
        'processing_timestamp': timestamp,
        'total_processed_documents': len(df),
        'validation_results': validation_results,
        'output_location': str(output_path)
    }
    
    logger.info(f"Report summary: {report_summary}")
    
    return output_path

@flow(name="keyword_extraction_pipeline")
def keyword_extraction_pipeline():
    """Main flow for keyword extraction pipeline."""
    logger.info("Starting keyword extraction pipeline...")
    
    # Generate documents
    raw_docs_path = generate_documents()
    
    # Parallel execution: exploration and cleaning
    explore_future = explore_data.submit(raw_docs_path)
    cleaned_docs_path = clean_data(raw_docs_path)
    
    # Wait for exploration to complete (though it doesn't produce output)
    explore_future.result()
    
    # Feature extraction
    processed_docs_path = extract_features(cleaned_docs_path)
    
    # Validation
    validation_results = validate_data(processed_docs_path)
    
    # Final reporting
    final_output = save_and_report(processed_docs_path, validation_results)
    
    logger.info("Keyword extraction pipeline completed successfully")
    return final_output

if __name__ == "__main__":
    # Schedule deployment would be configured here if specified
    # Example: flow.schedule(cron="0 0 * * *") for daily execution
    keyword_extraction_pipeline()