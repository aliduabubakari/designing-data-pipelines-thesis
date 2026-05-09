from prefect import flow, task
import pandas as pd
import os
from datetime import timedelta
import datetime

# Constants for file paths
PROCESSING_DIR = "/tmp/airflow_processing"
RAW_DOCUMENTS = os.path.join(PROCESSING_DIR, "raw_documents.parquet")
CLEANED_DOCUMENTS = os.path.join(PROCESSING_DIR, "cleaned_documents.parquet")
PROCESSED_DOCUMENTS = os.path.join(PROCESSING_DIR, "processed_documents.parquet")


@task(retries=1, retry_delay=timedelta(minutes=5))
def generate_documents():
    """Generate synthetic document data."""
    os.makedirs(PROCESSING_DIR, exist_ok=True)
    
    # Generate synthetic documents for keyword extraction
    data = {
        'id': range(1, 101),
        'text': [f'Document {i} content for keyword extraction analysis.' 
                 for i in range(1, 101)],
        'metadata': [{'source': 'synthetic', 'batch': 1} for _ in range(100)]
    }
    df = pd.DataFrame(data)
    df.to_parquet(RAW_DOCUMENTS)
    print(f"Generated {len(df)} synthetic documents at {RAW_DOCUMENTS}")
    return RAW_DOCUMENTS


@task(retries=1, retry_delay=timedelta(minutes=5))
def explore_data(raw_documents_path: str):
    """Log exploration statistics of the raw document data."""
    df = pd.read_parquet(raw_documents_path)
    
    # Log exploration statistics for observational analysis
    print(f"=== Data Exploration Report ===")
    print(f"Total documents: {len(df)}")
    print(f"Columns: {df.columns.tolist()}")
    print(f"Data types:\n{df.dtypes}")
    print(f"Sample text (first 3):\n{df['text'].head(3).tolist()}")
    
    return {"status": "exploration_complete", "record_count": len(df)}


@task(retries=1, retry_delay=timedelta(minutes=5))
def clean_data(raw_documents_path: str):
    """Clean and standardize the raw document data."""
    df = pd.read_parquet(raw_documents_path)
    
    # Clean and standardize text data
    df['text'] = df['text'].str.lower().str.strip()
    df['text_length'] = df['text'].str.len()
    df['cleaned'] = True
    
    df.to_parquet(CLEANED_DOCUMENTS)
    print(f"Cleaned {len(df)} documents at {CLEANED_DOCUMENTS}")
    return CLEANED_DOCUMENTS


@task(retries=1, retry_delay=timedelta(minutes=5))
def extract_features(cleaned_documents_path: str):
    """Extract keyword features and related document metrics."""
    df = pd.read_parquet(cleaned_documents_path)
    
    # Extract keyword features and document metrics
    df['word_count'] = df['text'].str.split().str.len()
    df['keywords'] = df['text'].str.split().apply(
        lambda x: list(set(x))[:5] if x else []
    )
    df['avg_word_length'] = df['text'].apply(
        lambda x: sum(len(w) for w in x.split()) / len(x.split()) 
        if x.split() else 0
    )
    
    df.to_parquet(PROCESSED_DOCUMENTS)
    print(f"Extracted features for {len(df)} documents at {PROCESSED_DOCUMENTS}")
    return PROCESSED_DOCUMENTS


@task(retries=1, retry_delay=timedelta(minutes=5))
def validate_data(processed_documents_path: str):
    """Validate processed data against business rules."""
    df = pd.read_parquet(processed_documents_path)
    
    # Validate data against business rules
    validation_results = {
        'total_records': len(df),
        'has_text': bool(df['text'].notna().all()),
        'has_keywords': bool(df['keywords'].apply(len).gt(0).all()),
        'valid_word_count': bool(df['word_count'].gt(0).all()),
        'all_cleaned': bool(df['cleaned'].all()),
        'validation_passed': True
    }
    
    # Check if all validations pass
    validation_results['validation_passed'] = all([
        validation_results['has_text'],
        validation_results['has_keywords'],
        validation_results['valid_word_count'],
        validation_results['all_cleaned']
    ])
    
    print(f"Validation results: {validation_results}")
    return validation_results


@task
def save_and_report(processed_documents_path: str, validation_results: dict):
    """Export final results and generate the output report."""
    df = pd.read_parquet(processed_documents_path)
    
    # Generate output filename with timestamp
    timestamp = datetime.datetime.now().strftime("%Y%m%d_%H%M%S")
    output_file = os.path.join(PROCESSING_DIR, f"final_output_{timestamp}.csv")
    
    # Export to CSV
    df.to_csv(output_file, index=False)
    
    # Generate final report
    print(f"=== Final Report ===")
    print(f"Output file: {output_file}")
    print(f"Total records processed: {len(df)}")
    print(f"Validation passed: {validation_results.get('validation_passed', False)}")
    print(f"Validation details: {validation_results}")
    
    return output_file


@flow(name="keyword_extraction_pipeline")
def keyword_extraction_pipeline():
    """
    Main flow for keyword extraction pipeline.
    
    Topology: fan_out_fan_in
    - generate_documents fans out to explore_data and clean_data
    - Main branch: clean_data -> extract_features -> validate_data -> save_and_report
    - Observational branch: explore_data (runs in parallel, independent)
    - save_and_report depends on both extract_features output and validate_data results
    
    Note: Schedule type and expression are unspecified.
    For deployment scheduling, use:
    prefect deployment build <module>:keyword_extraction_pipeline -n "keyword-extraction"
    """
    
    # Step 1: Generate documents (entry point)
    raw_docs_path = generate_documents()
    
    # Step 2: Fan out - explore_data and clean_data run in parallel
    explore_future = explore_data.submit(raw_docs_path)
    clean_future = clean_data.submit(raw_docs_path)
    
    # Wait for clean_data to complete (main branch continues)
    cleaned_docs_path = clean_future.result()
    
    # Step 3: Extract features (depends on clean_data)
    processed_docs_path = extract_features(cleaned_docs_path)
    
    # Step 4: Validate data (depends on extract_features)
    validation_results = validate_data(processed_docs_path)
    
    # Step 5: Save and report 
    # (depends on both extract_features output and validate_data results)
    output_file = save_and_report(processed_docs_path, validation_results)
    
    # Ensure explore_data completes (observational branch)
    explore_future.result()
    
    return output_file


if __name__ == '__main__':
    # Note: For deployment scheduling, configure via:
    # prefect deployment build keyword_extraction_pipeline.py:keyword_extraction_pipeline \
    #     -n "keyword-extraction-scheduled" \
    #     --cron "0 0 * * *"  # Daily at midnight (adjust as needed)
    # prefect deployment apply keyword_extraction_pipeline-deployment.yaml
    keyword_extraction_pipeline()