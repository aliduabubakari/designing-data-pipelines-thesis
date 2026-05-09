from prefect import flow, task
import pandas as pd
import os
from datetime import datetime
from typing import Dict, Any

# Constants
PROCESSING_DIR = "/tmp/airflow_processing"
RAW_DOCUMENTS_PATH = f"{PROCESSING_DIR}/raw_documents.parquet"
CLEANED_DOCUMENTS_PATH = f"{PROCESSING_DIR}/cleaned_documents.parquet"
PROCESSED_DOCUMENTS_PATH = f"{PROCESSING_DIR}/processed_documents.parquet"


@task(retries=1, retry_delay_seconds=300)
def generate_documents() -> str:
    """Generate synthetic document data."""
    os.makedirs(PROCESSING_DIR, exist_ok=True)
    
    # Generate synthetic documents
    data = {
        'id': range(1, 101),
        'text': [f"Document {i} content with keywords and text processing examples." 
                 for i in range(1, 101)],
        'metadata': [{'source': 'synthetic', 'batch': 1} for _ in range(100)]
    }
    df = pd.DataFrame(data)
    df.to_parquet(RAW_DOCUMENTS_PATH)
    
    return RAW_DOCUMENTS_PATH


@task(retries=1, retry_delay_seconds=300)
def explore_data(raw_documents_path: str) -> None:
    """Log exploration statistics of the raw document data."""
    df = pd.read_parquet(raw_documents_path)
    
    # Log exploration statistics
    print(f"Document count: {len(df)}")
    print(f"Columns: {df.columns.tolist()}")
    print(f"Data types:\n{df.dtypes}")
    print(f"Sample data:\n{df.head()}")


@task(retries=1, retry_delay_seconds=300)
def clean_data(raw_documents_path: str) -> str:
    """Clean and standardize the raw document data."""
    df = pd.read_parquet(raw_documents_path)
    
    # Clean and standardize data
    df['text'] = df['text'].str.lower().str.strip()
    df['text'] = df['text'].str.replace(r'[^\w\s]', '', regex=True)
    df['word_count'] = df['text'].str.split().str.len()
    
    df.to_parquet(CLEANED_DOCUMENTS_PATH)
    
    return CLEANED_DOCUMENTS_PATH


@task(retries=1, retry_delay_seconds=300)
def extract_features(cleaned_documents_path: str) -> str:
    """Extract keyword features and related document metrics."""
    df = pd.read_parquet(cleaned_documents_path)
    
    # Extract keyword features
    df['keyword_count'] = df['text'].str.split().str.len()
    df['avg_word_length'] = df['text'].apply(
        lambda x: sum(len(w) for w in x.split()) / len(x.split()) if x else 0
    )
    df['unique_words'] = df['text'].apply(lambda x: len(set(x.split())))
    
    df.to_parquet(PROCESSED_DOCUMENTS_PATH)
    
    return PROCESSED_DOCUMENTS_PATH


@task(retries=1, retry_delay_seconds=300)
def validate_data(processed_documents_path: str) -> Dict[str, Any]:
    """Validate processed data against business rules."""
    df = pd.read_parquet(processed_documents_path)
    
    validation_results = {
        'total_records': len(df),
        'null_check': df.isnull().sum().to_dict(),
        'valid': True,
        'issues': []
    }
    
    # Business rule validations
    if len(df) == 0:
        validation_results['valid'] = False
        validation_results['issues'].append('Empty dataset')
    
    if df['text'].isnull().any():
        validation_results['valid'] = False
        validation_results['issues'].append('Null text values found')
    
    print(f"Validation results: {validation_results}")
    
    return validation_results


@task
def save_and_report(processed_documents_path: str, 
                    validation_results: Dict[str, Any]) -> str:
    """Export final results and generate the output report."""
    df = pd.read_parquet(processed_documents_path)
    
    # Generate output filename with timestamp
    timestamp = datetime.now().strftime('%Y%m%d_%H%M%S')
    output_path = f"{PROCESSING_DIR}/final_output_{timestamp}.csv"
    
    df.to_csv(output_path, index=False)
    
    # Generate report
    print(f"Final output saved to: {output_path}")
    print(f"Validation status: "
          f"{'PASSED' if validation_results.get('valid', False) else 'FAILED'}")
    print(f"Total records processed: {validation_results.get('total_records', 0)}")
    
    return output_path


@flow(name="keyword_extraction_pipeline")
def keyword_extraction_pipeline() -> str:
    """
    Main flow for keyword extraction from documents.
    
    Pipeline ID: de_001_text_processing_keyword_extraction_from_documents
    Topology: fan_out_fan_in
    
    Note: Schedule is unspecified. For deployment scheduling, consider using
    Prefect deployments with a cron or interval schedule as appropriate.
    Example: prefect deployment build script.py:keyword_extraction_pipeline \
              --cron "0 0 * * *" --apply
    """
    
    # Step 1: Generate documents (entry point)
    raw_documents_path = generate_documents()
    
    # Step 2: Fan out - explore_data and clean_data run in parallel
    explore_future = explore_data.submit(raw_documents_path)
    clean_future = clean_data.submit(raw_documents_path)
    
    # Wait for clean_data to complete (needed for downstream tasks)
    cleaned_path = clean_future.result()
    
    # Step 3: Extract features (after clean_data)
    processed_documents_path = extract_features(cleaned_path)
    
    # Step 4: Validate data (after extract_features)
    validation_results = validate_data(processed_documents_path)
    
    # Step 5: Save and report (depends on both extract_features and validate_data)
    final_output = save_and_report(processed_documents_path, validation_results)
    
    # Ensure explore_data completes before flow ends (observational branch)
    explore_future.result()
    
    return final_output


if __name__ == '__main__':
    keyword_extraction_pipeline()