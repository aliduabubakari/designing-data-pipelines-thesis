import pandas as pd
import numpy as np
import logging
from datetime import datetime
from pathlib import Path
from typing import Dict, Any
import json

from prefect import flow, task
from prefect.tasks import task_input_hash
from prefect.futures import PrefectFuture
from prefect.logging import get_run_logger

# Configure processing directory
PROCESSING_DIR = Path("/tmp/airflow_processing")
PROCESSING_DIR.mkdir(parents=True, exist_ok=True)

@task(
    retries=1,
    retry_delay_seconds=300,
    cache_key_fn=task_input_hash,
    cache_expiration_seconds=3600
)
def generate_documents() -> str:
    """Generate synthetic document data."""
    logger = get_run_logger()
    logger.info("Generating synthetic documents...")
    
    # Create synthetic data
    np.random.seed(42)
    n_documents = 100
    data = {
        'document_id': [f'doc_{i:03d}' for i in range(n_documents)],
        'text': [f'This is document number {i} with some random content about topic {np.random.randint(1, 10)}.' 
                for i in range(n_documents)],
        'category': np.random.choice(['news', 'report', 'article', 'paper'], n_documents),
        'word_count': np.random.randint(50, 1000, n_documents),
        'created_date': pd.date_range('2023-01-01', periods=n_documents, freq='D').strftime('%Y-%m-%d')
    }
    
    df = pd.DataFrame(data)
    output_path = PROCESSING_DIR / "raw_documents.parquet"
    df.to_parquet(output_path, index=False)
    
    logger.info(f"Generated {n_documents} documents. Saved to {output_path}")
    return str(output_path)

@task(
    retries=1,
    retry_delay_seconds=300,
    cache_key_fn=task_input_hash,
    cache_expiration_seconds=3600
)
def explore_data(raw_documents_path: str) -> Dict[str, Any]:
    """Log exploration statistics of the raw document data."""
    logger = get_run_logger()
    logger.info("Exploring raw document data...")
    
    df = pd.read_parquet(raw_documents_path)
    
    # Calculate and log statistics
    stats = {
        'total_documents': len(df),
        'categories': df['category'].value_counts().to_dict(),
        'avg_word_count': df['word_count'].mean(),
        'min_word_count': df['word_count'].min(),
        'max_word_count': df['word_count'].max(),
        'date_range': {
            'min': df['created_date'].min(),
            'max': df['created_date'].max()
        }
    }
    
    logger.info(f"Exploration Statistics:")
    logger.info(f"  Total documents: {stats['total_documents']}")
    logger.info(f"  Categories: {stats['categories']}")
    logger.info(f"  Average word count: {stats['avg_word_count']:.2f}")
    logger.info(f"  Word count range: {stats['min_word_count']} - {stats['max_word_count']}")
    logger.info(f"  Date range: {stats['date_range']['min']} to {stats['date_range']['max']}")
    
    return stats

@task(
    retries=1,
    retry_delay_seconds=300,
    cache_key_fn=task_input_hash,
    cache_expiration_seconds=3600
)
def clean_data(raw_documents_path: str) -> str:
    """Clean and standardize the raw document data."""
    logger = get_run_logger()
    logger.info("Cleaning document data...")
    
    df = pd.read_parquet(raw_documents_path)
    
    # Cleaning operations
    # 1. Standardize text (lowercase, remove extra whitespace)
    df['text'] = df['text'].str.lower().str.strip()
    
    # 2. Remove documents with too few words
    min_word_threshold = 10
    df = df[df['word_count'] >= min_word_threshold]
    
    # 3. Standardize category names
    df['category'] = df['category'].str.lower().str.strip()
    
    # 4. Ensure date format consistency
    df['created_date'] = pd.to_datetime(df['created_date']).dt.strftime('%Y-%m-%d')
    
    # 5. Add cleaning metadata
    df['cleaned_at'] = datetime.now().strftime('%Y-%m-%d %H:%M:%S')
    
    output_path = PROCESSING_DIR / "cleaned_documents.parquet"
    df.to_parquet(output_path, index=False)
    
    logger.info(f"Cleaned {len(df)} documents. Removed {100 - len(df)} documents.")
    logger.info(f"Saved cleaned data to {output_path}")
    
    return str(output_path)

@task(
    retries=1,
    retry_delay_seconds=300,
    cache_key_fn=task_input_hash,
    cache_expiration_seconds=3600
)
def extract_features(cleaned_documents_path: str) -> str:
    """Extract keyword features and related document metrics from the cleaned dataset."""
    logger = get_run_logger()
    logger.info("Extracting features from cleaned documents...")
    
    df = pd.read_parquet(cleaned_documents_path)
    
    # Feature extraction logic
    # 1. Extract basic text features
    df['char_count'] = df['text'].str.len()
    df['sentence_count'] = df['text'].str.count(r'[.!?]+')
    df['avg_word_length'] = df['text'].str.split().apply(
        lambda words: np.mean([len(w) for w in words]) if words else 0
    )
    
    # 2. Extract keyword features (simplified example)
    # Common keywords to look for
    common_keywords = ['document', 'content', 'topic', 'number', 'random']
    
    keyword_features = {}
    for keyword in common_keywords:
        df[f'contains_{keyword}'] = df['text'].str.contains(keyword, case=False).astype(int)
        keyword_features[keyword] = df[f'contains_{keyword}'].sum()
    
    # 3. Calculate readability score (simplified)
    df['readability_score'] = df.apply(
        lambda row: min(100, max(0, 100 - (row['word_count'] / 10) + (row['avg_word_length'] * 5))),
        axis=1
    )
    
    # 4. Add feature extraction metadata
    df['features_extracted_at'] = datetime.now().strftime('%Y-%m-%d %H:%M:%S')
    
    output_path = PROCESSING_DIR / "processed_documents.parquet"
    df.to_parquet(output_path, index=False)
    
    logger.info(f"Extracted features for {len(df)} documents.")
    logger.info(f"Keyword occurrences: {keyword_features}")
    logger.info(f"Saved processed data to {output_path}")
    
    return str(output_path)

@task(
    retries=1,
    retry_delay_seconds=300,
    cache_key_fn=task_input_hash,
    cache_expiration_seconds=3600
)
def validate_data(processed_documents_path: str) -> Dict[str, Any]:
    """Validate processed data against business rules."""
    logger = get_run_logger()
    logger.info("Validating processed data...")
    
    df = pd.read_parquet(processed_documents_path)
    
    validation_results = {
        'timestamp': datetime.now().isoformat(),
        'total_records': len(df),
        'validation_checks': {},
        'passed': True,
        'issues': []
    }
    
    # Business rule validations
    validation_checks = {
        'min_word_count': df['word_count'].min() >= 10,
        'max_word_count': df['word_count'].max() <= 10000,
        'readability_range': df['readability_score'].between(0, 100).all(),
        'no_null_text': df['text'].notna().all(),
        'valid_dates': pd.to_datetime(df['created_date'], errors='coerce').notna().all(),
        'category_not_empty': df['category'].str.len().min() > 0
    }
    
    validation_results['validation_checks'] = validation_checks
    
    # Check for failures
    for check_name, passed in validation_checks.items():
        if not passed:
            validation_results['passed'] = False
            validation_results['issues'].append(f"Validation failed: {check_name}")
    
    # Additional quality metrics
    validation_results['quality_metrics'] = {
        'avg_readability': df['readability_score'].mean(),
        'data_completeness': df.notna().mean().to_dict(),
        'category_distribution': df['category'].value_counts().to_dict()
    }
    
    logger.info(f"Validation completed. Passed: {validation_results['passed']}")
    logger.info(f"Validation checks: {validation_checks}")
    
    if not validation_results['passed']:
        logger.warning(f"Validation issues: {validation_results['issues']}")
    
    return validation_results

@task(
    retries=1,
    retry_delay_seconds=300,
    cache_key_fn=task_input_hash,
    cache_expiration_seconds=3600
)
def save_and_report(processed_documents_path: str, validation_results: Dict[str, Any]) -> str:
    """Export final results and generate the output report."""
    logger = get_run_logger()
    logger.info("Saving final results and generating report...")
    
    df = pd.read_parquet(processed_documents_path)
    
    # Generate timestamp for unique filename
    timestamp = datetime.now().strftime('%Y%m%d_%H%M%S')
    
    # Save final CSV output
    csv_output_path = PROCESSING_DIR / f"final_output_{timestamp}.csv"
    df.to_csv(csv_output_path, index=False)
    
    # Generate report JSON
    report = {
        'pipeline_id': 'de_001_text_processing_keyword_extraction_from_documents',
        'execution_timestamp': datetime.now().isoformat(),
        'input_files': {
            'processed_documents': processed_documents_path
        },
        'output_files': {
            'final_csv': str(csv_output_path)
        },
        'statistics': {
            'total_documents': len(df),
            'categories_count': len(df['category'].unique()),
            'avg_word_count': float(df['word_count'].mean()),
            'avg_readability': float(df['readability_score'].mean())
        },
        'validation_summary': validation_results
    }
    
    # Save report
    report_path = PROCESSING_DIR / f"pipeline_report_{timestamp}.json"
    with open(report_path, 'w') as f:
        json.dump(report, f, indent=2, default=str)
    
    logger.info(f"Saved final CSV to {csv_output_path}")
    logger.info(f"Generated report at {report_path}")
    logger.info(f"Pipeline completed successfully. Processed {len(df)} documents.")
    
    return str(csv_output_path)

@flow(
    name="keyword_extraction_pipeline",
    description="Generate synthetic documents, clean and standardize them, extract keyword features, validate the processed data, and produce a final report."
)
def keyword_extraction_pipeline():
    """Main flow for keyword extraction pipeline."""
    logger = get_run_logger()
    logger.info("Starting keyword extraction pipeline...")
    
    # Generate documents
    raw_docs_path = generate_documents()
    
    # Parallel execution: exploration and cleaning
    explore_future: PrefectFuture = explore_data.submit(raw_docs_path)
    cleaned_docs_path = clean_data(raw_docs_path)
    
    # Wait for exploration to complete (though it doesn't affect downstream)
    explore_results = explore_future.result()
    
    # Feature extraction
    processed_docs_path = extract_features(cleaned_docs_path)
    
    # Parallel validation and reporting preparation
    validation_future: PrefectFuture = validate_data.submit(processed_docs_path)
    
    # Get validation results
    validation_results = validation_future.result()
    
    # Final save and report
    final_output_path = save_and_report(processed_docs_path, validation_results)
    
    logger.info(f"Pipeline completed. Final output: {final_output_path}")
    return final_output_path

if __name__ == "__main__":
    # Schedule type: unknown - would need to be configured via deployment
    # Example deployment scheduling comment:
    # To schedule this flow, create a deployment with:
    # prefect deployment build keyword_extraction_pipeline.py:keyword_extraction_pipeline -n prod --interval 3600
    # or use cron: --cron "0 0 * * *"
    
    # Execute the flow
    keyword_extraction_pipeline()