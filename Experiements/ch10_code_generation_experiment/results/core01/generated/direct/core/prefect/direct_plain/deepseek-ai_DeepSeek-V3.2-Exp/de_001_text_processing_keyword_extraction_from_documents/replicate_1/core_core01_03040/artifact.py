import pandas as pd
import numpy as np
import os
import json
from datetime import datetime
from pathlib import Path
from typing import Dict, Any
from prefect import flow, task
from prefect.tasks import task_input_hash
from prefect.futures import PrefectFuture
import asyncio

# Constants
PROCESSING_DIR = Path("/tmp/airflow_processing")
PROCESSING_DIR.mkdir(parents=True, exist_ok=True)

@task(retries=1, retry_delay_seconds=300, cache_key_fn=task_input_hash)
def generate_documents() -> str:
    """Generate synthetic document data."""
    # Create synthetic data
    np.random.seed(42)
    n_docs = 100
    data = {
        'doc_id': [f'doc_{i:03d}' for i in range(n_docs)],
        'text': [f'This is document number {i} with some keywords like data, processing, and analysis.' for i in range(n_docs)],
        'category': np.random.choice(['technical', 'business', 'scientific'], n_docs),
        'length': np.random.randint(100, 1000, n_docs),
        'created_at': [datetime.now().isoformat() for _ in range(n_docs)]
    }
    
    df = pd.DataFrame(data)
    output_path = PROCESSING_DIR / "raw_documents.parquet"
    df.to_parquet(output_path)
    print(f"Generated {n_docs} documents at {output_path}")
    return str(output_path)

@task(retries=1, retry_delay_seconds=300)
def explore_data(raw_documents_path: str) -> None:
    """Log exploration statistics of the raw document data."""
    df = pd.read_parquet(raw_documents_path)
    
    print("=== Raw Data Exploration ===")
    print(f"Total documents: {len(df)}")
    print(f"Columns: {list(df.columns)}")
    print(f"Categories distribution:\n{df['category'].value_counts()}")
    print(f"Text length stats:\nMin: {df['length'].min()}, Max: {df['length'].max()}, Mean: {df['length'].mean():.2f}")
    print("===========================")

@task(retries=1, retry_delay_seconds=300, cache_key_fn=task_input_hash)
def clean_data(raw_documents_path: str) -> str:
    """Clean and standardize the raw document data."""
    df = pd.read_parquet(raw_documents_path)
    
    # Cleaning steps
    df_clean = df.copy()
    df_clean['text'] = df_clean['text'].str.lower().str.strip()
    df_clean['category'] = df_clean['category'].str.lower().str.strip()
    
    # Remove any rows with empty text
    df_clean = df_clean[df_clean['text'].str.len() > 0]
    
    output_path = PROCESSING_DIR / "cleaned_documents.parquet"
    df_clean.to_parquet(output_path)
    print(f"Cleaned {len(df_clean)} documents. Saved to {output_path}")
    return str(output_path)

@task(retries=1, retry_delay_seconds=300, cache_key_fn=task_input_hash)
def extract_features(cleaned_documents_path: str) -> str:
    """Extract keyword features and related document metrics from the cleaned dataset."""
    df = pd.read_parquet(cleaned_documents_path)
    
    # Feature extraction logic
    keywords = ['data', 'processing', 'analysis', 'keyword', 'document', 'feature']
    
    features = []
    for idx, row in df.iterrows():
        text = row['text']
        # Count keyword occurrences
        keyword_counts = {kw: text.count(kw) for kw in keywords}
        # Calculate basic text metrics
        word_count = len(text.split())
        char_count = len(text)
        avg_word_length = char_count / max(word_count, 1)
        
        features.append({
            'doc_id': row['doc_id'],
            'word_count': word_count,
            'char_count': char_count,
            'avg_word_length': avg_word_length,
            **keyword_counts,
            'category': row['category'],
            'original_length': row['length']
        })
    
    df_features = pd.DataFrame(features)
    output_path = PROCESSING_DIR / "processed_documents.parquet"
    df_features.to_parquet(output_path)
    print(f"Extracted features for {len(df_features)} documents. Saved to {output_path}")
    return str(output_path)

@task(retries=1, retry_delay_seconds=300)
def validate_data(processed_documents_path: str) -> Dict[str, Any]:
    """Validate processed data against business rules."""
    df = pd.read_parquet(processed_documents_path)
    
    validation_results = {
        'total_documents': len(df),
        'validation_passed': True,
        'issues': [],
        'timestamp': datetime.now().isoformat()
    }
    
    # Business rule 1: All documents must have positive word count
    if (df['word_count'] <= 0).any():
        validation_results['validation_passed'] = False
        validation_results['issues'].append("Some documents have non-positive word count")
    
    # Business rule 2: All keyword counts must be non-negative
    keyword_cols = [col for col in df.columns if col in ['data', 'processing', 'analysis', 'keyword', 'document', 'feature']]
    for col in keyword_cols:
        if (df[col] < 0).any():
            validation_results['validation_passed'] = False
            validation_results['issues'].append(f"Negative values found in {col}")
    
    # Business rule 3: No missing values in critical columns
    critical_cols = ['doc_id', 'word_count', 'category']
    for col in critical_cols:
        if df[col].isnull().any():
            validation_results['validation_passed'] = False
            validation_results['issues'].append(f"Missing values found in {col}")
    
    print(f"Validation {'PASSED' if validation_results['validation_passed'] else 'FAILED'}")
    if validation_results['issues']:
        print(f"Issues: {validation_results['issues']}")
    
    return validation_results

@task
def save_and_report(processed_documents_path: str, validation_results: Dict[str, Any]) -> str:
    """Export final results and generate the output report."""
    df = pd.read_parquet(processed_documents_path)
    
    # Save final CSV
    timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
    output_path = PROCESSING_DIR / f"final_output_{timestamp}.csv"
    df.to_csv(output_path, index=False)
    
    # Generate report
    report_path = PROCESSING_DIR / f"report_{timestamp}.json"
    report = {
        'pipeline_id': 'de_001_text_processing_keyword_extraction_from_documents',
        'execution_time': datetime.now().isoformat(),
        'total_documents_processed': len(df),
        'validation_results': validation_results,
        'output_files': {
            'processed_data': str(output_path),
            'report': str(report_path)
        },
        'summary_statistics': {
            'avg_word_count': df['word_count'].mean(),
            'total_keywords': df[['data', 'processing', 'analysis', 'keyword', 'document', 'feature']].sum().sum(),
            'categories': df['category'].value_counts().to_dict()
        }
    }
    
    with open(report_path, 'w') as f:
        json.dump(report, f, indent=2)
    
    print(f"Final output saved to {output_path}")
    print(f"Report saved to {report_path}")
    return str(output_path)

@flow(name="keyword_extraction_pipeline")
def keyword_extraction_pipeline():
    """Main flow for keyword extraction pipeline."""
    # Schedule comment: Deployment scheduling can be configured via Prefect deployments
    # Example: @flow(schedule=CronSchedule(cron="0 0 * * *"))
    
    # Step 1: Generate documents
    raw_docs_path = generate_documents()
    
    # Step 2: Parallel execution of exploration and cleaning
    explore_future = explore_data.submit(raw_docs_path)
    cleaned_docs_path = clean_data(raw_docs_path)
    
    # Wait for exploration to complete (though it doesn't produce output needed downstream)
    explore_future.result()
    
    # Step 3: Extract features
    processed_docs_path = extract_features(cleaned_docs_path)
    
    # Step 4: Validate data
    validation_results = validate_data(processed_docs_path)
    
    # Step 5: Save and report
    final_output = save_and_report(processed_docs_path, validation_results)
    
    return final_output

if __name__ == "__main__":
    keyword_extraction_pipeline()