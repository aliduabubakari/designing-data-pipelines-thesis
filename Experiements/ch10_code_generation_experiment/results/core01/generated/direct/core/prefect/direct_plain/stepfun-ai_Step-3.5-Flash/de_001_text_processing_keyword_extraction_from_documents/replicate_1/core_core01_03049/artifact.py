import os
import pandas as pd
from datetime import datetime, timedelta
from prefect import flow, task

# Processing directory
PROCESSING_DIR = "/tmp/airflow_processing"


@task(retries=1, retry_delay=timedelta(minutes=5))
def generate_documents():
    """Generate synthetic document data and save as parquet."""
    os.makedirs(PROCESSING_DIR, exist_ok=True)
    output_path = os.path.join(PROCESSING_DIR, "raw_documents.parquet")
    
    # Generate synthetic data
    data = {
        'document_id': range(100),
        'text': [f"Sample document {i} with some text to process." for i in range(100)],
        'author': [f"Author_{i%10}" for i in range(100)],
        'timestamp': [datetime.now() - timedelta(days=i) for i in range(100)]
    }
    df = pd.DataFrame(data)
    df.to_parquet(output_path, index=False)
    return output_path


@task(retries=1, retry_delay=timedelta(minutes=5))
def explore_data(raw_documents_path: str):
    """Log exploration statistics of the raw document data."""
    df = pd.read_parquet(raw_documents_path)
    print(f"Raw Data Exploration:")
    print(f"  Shape: {df.shape}")
    print(f"  Columns: {df.columns.tolist()}")
    print(f"  Sample data:\n{df.head(3)}")
    print(f"  Data types:\n{df.dtypes}")
    # No output artifacts - purely observational


@task(retries=1, retry_delay=timedelta(minutes=5))
def clean_data(raw_documents_path: str):
    """Clean and standardize the raw document data."""
    df = pd.read_parquet(raw_documents_path)
    
    # Perform cleaning operations
    df_clean = df.copy()
    # Standardize text: lowercase, strip whitespace
    df_clean['text'] = df_clean['text'].str.lower().str.strip()
    # Remove rows with empty text
    df_clean = df_clean[df_clean['text'].str.len() > 0]
    # Reset index
    df_clean = df_clean.reset_index(drop=True)
    
    output_path = os.path.join(PROCESSING_DIR, "cleaned_documents.parquet")
    df_clean.to_parquet(output_path, index=False)
    return output_path


@task(retries=1, retry_delay=timedelta(minutes=5))
def extract_features(cleaned_documents_path: str):
    """Extract keyword features and related document metrics."""
    df = pd.read_parquet(cleaned_documents_path)
    
    # Feature engineering
    df_features = df.copy()
    # Word count
    df_features['word_count'] = df_features['text'].str.split().str.len()
    # Character count
    df_features['char_count'] = df_features['text'].str.len()
    # Extract first word as simple keyword
    df_features['primary_keyword'] = df_features['text'].str.split().str[0]
    # Text completeness (has period)
    df_features['has_period'] = df_features['text'].str.contains(r'\.').astype(int)
    
    output_path = os.path.join(PROCESSING_DIR, "processed_documents.parquet")
    df_features.to_parquet(output_path, index=False)
    return output_path


@task(retries=1, retry_delay=timedelta(minutes=5))
def validate_data(processed_documents_path: str):
    """Validate processed data against business rules."""
    df = pd.read_parquet(processed_documents_path)
    
    validation_results = {
        'valid': True,
        'errors': [],
        'warnings': []
    }
    
    # Business rule: word_count must be positive
    if (df['word_count'] <= 0).any():
        validation_results['valid'] = False
        validation_results['errors'].append("Found documents with non-positive word count")
    
    # Business rule: primary_keyword should not be empty
    if df['primary_keyword'].isna().any() or (df['primary_keyword'] == '').any():
        validation_results['warnings'].append("Found documents with empty primary_keyword")
    
    # Business rule: char_count should be at least word_count (rough check)
    if (df['char_count'] < df['word_count']).any():
        validation_results['warnings'].append("Found documents where char_count < word_count")
    
    # Data quality: check for duplicates
    duplicate_count = df.duplicated(subset=['document_id']).sum()
    if duplicate_count > 0:
        validation_results['warnings'].append(f"Found {duplicate_count} duplicate document_ids")
    
    print(f"Validation Results: {validation_results}")
    return validation_results


@task
def save_and_report(processed_documents_path: str, validation_results: dict):
    """Export final results and generate the output report."""
    df = pd.read_parquet(processed_documents_path)
    
    # Generate summary statistics
    summary = {
        'total_documents': len(df),
        'avg_word_count': df['word_count'].mean(),
        'avg_char_count': df['char_count'].mean(),
        'documents_with_period': df['has_period'].sum(),
        'validation_passed': validation_results['valid'],
        'validation_errors': len(validation_results['errors']),
        'validation_warnings': len(validation_results['warnings'])
    }
    
    # Create report DataFrame
    report_df = pd.DataFrame([summary])
    
    # Save report with timestamp
    timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
    output_path = os.path.join(PROCESSING_DIR, f"final_output_{timestamp}.csv")
    report_df.to_csv(output_path, index=False)
    
    # Also save the processed data with validation flags
    processed_output_path = os.path.join(PROCESSING_DIR, f"processed_with_validation_{timestamp}.parquet")
    df['validation_passed'] = validation_results['valid']
    df.to_parquet(processed_output_path, index=False)
    
    print(f"Report saved to: {output_path}")
    print(f"Processed data with validation flags saved to: {processed_output_path}")
    print(f"Summary: {summary}")


@flow(name="keyword_extraction_pipeline")
def keyword_extraction_pipeline():
    """
    Main pipeline flow:
    1. Generate synthetic documents
    2. Explore raw data (parallel branch - observational)
    3. Clean and standardize data
    4. Extract keyword features
    5. Validate processed data
    6. Save final results and generate report
    """
    # Step 1: Generate documents
    raw_path = generate_documents()
    
    # Step 2: Explore data (parallel branch - doesn't affect main flow)
    explore_data.submit(raw_path)
    
    # Main branch continues with cleaned data
    cleaned_path = clean_data(raw_path)
    processed_path = extract_features(cleaned_path)
    validation_results = validate_data(processed_path)
    save_and_report(processed_path, validation_results)


if __name__ == '__main__':
    # Local execution
    keyword_extraction_pipeline()
    # Note: For scheduling, this flow would be deployed with a schedule configuration
    # e.g., using a Prefect deployment with a cron schedule if needed