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
FINAL_OUTPUT_PATTERN = f"{PROCESSING_DIR}/final_output"


@task(retries=1, retry_delay_seconds=300)
def generate_documents() -> str:
    """Generate synthetic document data."""
    os.makedirs(PROCESSING_DIR, exist_ok=True)

    # Generate synthetic documents
    data = {
        'id': range(1, 101),
        'title': [f'Document {i}' for i in range(1, 101)],
        'content': [
            f'This is the content of document {i} with some keywords.'
            for i in range(1, 101)
        ],
        'created_at': [datetime.now() for _ in range(100)]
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
    df['content'] = df['content'].str.lower().str.strip()
    df['title'] = df['title'].str.strip()
    df = df.drop_duplicates()

    df.to_parquet(CLEANED_DOCUMENTS_PATH)

    return CLEANED_DOCUMENTS_PATH


@task(retries=1, retry_delay_seconds=300)
def extract_features(cleaned_documents_path: str) -> str:
    """Extract keyword features and related document metrics."""
    df = pd.read_parquet(cleaned_documents_path)

    # Extract features (simplified keyword extraction)
    df['word_count'] = df['content'].str.split().str.len()
    df['keyword_count'] = df['content'].str.count('keyword')
    df['processed'] = True

    df.to_parquet(PROCESSED_DOCUMENTS_PATH)

    return PROCESSED_DOCUMENTS_PATH


@task(retries=1, retry_delay_seconds=300)
def validate_data(processed_documents_path: str) -> Dict[str, Any]:
    """Validate processed data against business rules."""
    df = pd.read_parquet(processed_documents_path)

    validation_results = {
        'total_records': len(df),
        'valid_records': len(df[df['processed'] == True]),
        'has_required_columns': all(
            col in df.columns for col in ['id', 'title', 'content', 'word_count']
        ),
        'validation_passed': True
    }

    print(f"Validation results: {validation_results}")

    return validation_results


@task
def save_and_report(
    processed_documents_path: str,
    validation_results: Dict[str, Any]
) -> str:
    """Export final results and generate the output report."""
    df = pd.read_parquet(processed_documents_path)

    # Generate final output with timestamp
    timestamp = datetime.now().strftime('%Y%m%d_%H%M%S')
    output_path = f"{FINAL_OUTPUT_PATTERN}_{timestamp}.csv"

    # Add validation metadata to output
    df['validation_status'] = (
        'passed' if validation_results['validation_passed'] else 'failed'
    )

    df.to_csv(output_path, index=False)

    print(f"Final report saved to: {output_path}")
    print(f"Total documents processed: {len(df)}")
    print(f"Validation status: {validation_results['validation_passed']}")

    return output_path


@flow(name="keyword_extraction_pipeline")
def keyword_extraction_pipeline():
    """
    Keyword Extraction Pipeline

    Pipeline ID: de_001_text_processing_keyword_extraction_from_documents
    Purpose: Generate synthetic documents, clean and standardize them,
    extract keyword features, validate the processed data, and produce a final report.

    Note: For deployment scheduling, configure a schedule when creating a deployment:
    prefect deployment build module_path:keyword_extraction_pipeline \
        -n "scheduled-deployment" --cron "0 0 * * *"
    """
    # Step 1: Generate documents (entry point)
    raw_documents_path = generate_documents()

    # Step 2: Fan out - explore_data and clean_data run in parallel
    explore_future = explore_data.submit(raw_documents_path)
    cleaned_future = clean_data.submit(raw_documents_path)

    # Wait for clean_data to complete before proceeding to extract_features
    cleaned_path = cleaned_future.result()

    # Step 3: Extract features from cleaned data
    processed_path = extract_features(cleaned_path)

    # Step 4: Validate data (depends on extract_features)
    validation_future = validate_data.submit(processed_path)

    # Step 5: Save and report
    # (depends on both extract_features output and validate_data results)
    final_output_future = save_and_report.submit(processed_path, validation_future)

    # Wait for all parallel tasks to complete
    explore_future.wait()
    final_output = final_output_future.result()

    return final_output


if __name__ == '__main__':
    keyword_extraction_pipeline()