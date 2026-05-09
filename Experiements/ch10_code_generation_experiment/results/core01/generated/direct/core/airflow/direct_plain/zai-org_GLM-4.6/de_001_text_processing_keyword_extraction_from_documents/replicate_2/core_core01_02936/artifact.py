from __future__ import annotations

import os
import pandas as pd
from datetime import datetime, timedelta

from airflow.models.dag import DAG
from airflow.operators.python import PythonOperator
from airflow.utils.task_group import TaskGroup

default_args = {
    "owner": "airflow",
    "depends_on_past": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
    "start_date": datetime(2024, 1, 1),
}

PROCESSING_DIR = "/tmp/airflow_processing"
RAW_DOCS_PATH = os.path.join(PROCESSING_DIR, "raw_documents.parquet")
CLEAN_DOCS_PATH = os.path.join(PROCESSING_DIR, "cleaned_documents.parquet")
PROCESSED_DOCS_PATH = os.path.join(PROCESSING_DIR, "processed_documents.parquet")
FINAL_OUTPUT_PATTERN = os.path.join(PROCESSING_DIR, "final_output_*.csv")


def generate_documents():
    """Generate synthetic document data."""
    os.makedirs(PROCESSING_DIR, exist_ok=True)
    
    # Generate synthetic documents
    documents = []
    for i in range(100):
        documents.append({
            "id": i,
            "text": f"This is sample document number {i}. It contains various words and phrases.",
            "source": "synthetic",
            "created_at": datetime.now().isoformat()
        })
    
    df = pd.DataFrame(documents)
    df.to_parquet(RAW_DOCS_PATH, index=False)
    print(f"Generated {len(df)} synthetic documents to {RAW_DOCS_PATH}")


def explore_data():
    """Log exploration statistics of the raw document data."""
    if not os.path.exists(RAW_DOCS_PATH):
        raise FileNotFoundError(f"Raw documents file not found: {RAW_DOCS_PATH}")
    
    df = pd.read_parquet(RAW_DOCS_PATH)
    
    # Log exploration statistics
    print("=== Data Exploration ===")
    print(f"Total documents: {len(df)}")
    print(f"Columns: {list(df.columns)}")
    print(f"Average text length: {df['text'].str.len().mean():.2f}")
    print(f"Unique sources: {df['source'].nunique()}")
    print(f"Source distribution:\n{df['source'].value_counts()}")
    print("=== End Exploration ===")


def clean_data():
    """Clean and standardize the raw document data."""
    if not os.path.exists(RAW_DOCS_PATH):
        raise FileNotFoundError(f"Raw documents file not found: {RAW_DOCS_PATH}")
    
    df = pd.read_parquet(RAW_DOCS_PATH)
    
    # Clean and standardize
    df['text'] = df['text'].str.lower().str.strip()
    df['text'] = df['text'].str.replace(r'\s+', ' ', regex=True)
    df['word_count'] = df['text'].str.split().str.len()
    df['char_count'] = df['text'].str.len()
    
    # Remove documents with empty text after cleaning
    df = df[df['text'].str.len() > 0].reset_index(drop=True)
    
    df.to_parquet(CLEAN_DOCS_PATH, index=False)
    print(f"Cleaned {len(df)} documents to {CLEAN_DOCS_PATH}")


def extract_features():
    """Extract keyword features and related document metrics from the cleaned dataset."""
    if not os.path.exists(CLEAN_DOCS_PATH):
        raise FileNotFoundError(f"Cleaned documents file not found: {CLEAN_DOCS_PATH}")
    
    df = pd.read_parquet(CLEAN_DOCS_PATH)
    
    # Extract keyword features
    common_words = ['this', 'is', 'the', 'and', 'or', 'but', 'in', 'on', 'at', 'to', 'for']
    
    def extract_keywords(text):
        words = text.split()
        keywords = [w for w in words if w not in common_words and len(w) > 3]
        return keywords[:5]  # Top 5 keywords
    
    df['keywords'] = df['text'].apply(extract_keywords)
    df['keyword_count'] = df['keywords'].str.len()
    df['has_numbers'] = df['text'].str.contains(r'\d', regex=True)
    df['sentence_count'] = df['text'].str.count(r'[.!?]')
    
    df.to_parquet(PROCESSED_DOCS_PATH, index=False)
    print(f"Extracted features for {len(df)} documents to {PROCESSED_DOCS_PATH}")


def validate_data():
    """Validate processed data against business rules."""
    if not os.path.exists(PROCESSED_DOCS_PATH):
        raise FileNotFoundError(f"Processed documents file not found: {PROCESSED_DOCS_PATH}")
    
    df = pd.read_parquet(PROCESSED_DOCS_PATH)
    
    validation_results = {
        "total_documents": len(df),
        "valid_documents": 0,
        "invalid_documents": 0,
        "validation_errors": []
    }
    
    # Business rules validation
    for idx, row in df.iterrows():
        is_valid = True
        errors = []
        
        if not row['text'] or len(row['text']) < 10:
            is_valid = False
            errors.append("Text too short")
        
        if row['word_count'] < 3:
            is_valid = False
            errors.append("Too few words")
        
        if row['keyword_count'] == 0:
            is_valid = False
            errors.append("No keywords extracted")
        
        if is_valid:
            validation_results["valid_documents"] += 1
        else:
            validation_results["invalid_documents"] += 1
            validation_results["validation_errors"].append({
                "document_id": row['id'],
                "errors": errors
            })
    
    # Store validation results in XCom
    validation_summary = {
        "total": validation_results["total_documents"],
        "valid": validation_results["valid_documents"],
        "invalid": validation_results["invalid_documents"],
        "validity_rate": validation_results["valid_documents"] / validation_results["total_documents"] * 100
    }
    
    print(f"Validation Summary: {validation_summary}")
    return validation_results


def save_and_report(ti):
    """Export final results and generate the output report."""
    if not os.path.exists(PROCESSED_DOCS_PATH):
        raise FileNotFoundError(f"Processed documents file not found: {PROCESSED_DOCS_PATH}")
    
    # Get validation results from XCom
    validation_results = ti.xcom_pull(task_ids="validate_data")
    
    df = pd.read_parquet(PROCESSED_DOCS_PATH)
    
    # Prepare final report data
    report_data = []
    for idx, row in df.iterrows():
        report_data.append({
            "document_id": row['id'],
            "text_preview": row['text'][:100] + "..." if len(row['text']) > 100 else row['text'],
            "word_count": row['word_count'],
            "keyword_count": row['keyword_count'],
            "keywords": ", ".join(row['keywords']),
            "has_numbers": row['has_numbers'],
            "sentence_count": row['sentence_count']
        })
    
    report_df = pd.DataFrame(report_data)
    
    # Save final output with timestamp
    timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
    output_path = os.path.join(PROCESSING_DIR, f"final_output_{timestamp}.csv")
    report_df.to_csv(output_path, index=False)
    
    # Generate validation report
    validation_report_path = os.path.join(PROCESSING_DIR, f"validation_report_{timestamp}.txt")
    with open(validation_report_path, 'w') as f:
        f.write(f"Validation Report - {timestamp}\n")
        f.write("=" * 50 + "\n")
        f.write(f"Total Documents: {validation_results['total_documents']}\n")
        f.write(f"Valid Documents: {validation_results['valid_documents']}\n")
        f.write(f"Invalid Documents: {validation_results['invalid_documents']}\n")
        f.write(f"Validity Rate: {validation_results['valid_documents'] / validation_results['total_documents'] * 100:.2f}%\n")
        
        if validation_results['validation_errors']:
            f.write("\nValidation Errors:\n")
            for error in validation_results['validation_errors'][:10]:  # Limit to first 10 errors
                f.write(f"Document {error['document_id']}: {', '.join(error['errors'])}\n")
    
    print(f"Final report saved to {output_path}")
    print(f"Validation report saved to {validation_report_path}")


with DAG(
    dag_id="de_001_text_processing_keyword_extraction_from_documents",
    dag_display_name="keyword_extraction_pipeline",
    default_args=default_args,
    schedule_interval=None,
    catchup=False,
    tags=["text_processing", "batch", "keyword_extraction"],
    description="Generate synthetic documents, clean and standardize them, extract keyword features, validate the processed data, and produce a final report.",
) as dag:
    
    generate_documents_task = PythonOperator(
        task_id="generate_documents",
        python_callable=generate_documents,
    )
    
    explore_data_task = PythonOperator(
        task_id="explore_data",
        python_callable=explore_data,
    )
    
    clean_data_task = PythonOperator(
        task_id="clean_data",
        python_callable=clean_data,
    )
    
    extract_features_task = PythonOperator(
        task_id="extract_features",
        python_callable=extract_features,
    )
    
    validate_data_task = PythonOperator(
        task_id="validate_data",
        python_callable=validate_data,
    )
    
    save_and_report_task = PythonOperator(
        task_id="save_and_report",
        python_callable=save_and_report,
    )
    
    # Define dependencies
    generate_documents_task >> [explore_data_task, clean_data_task]
    clean_data_task >> extract_features_task
    extract_features_task >> [validate_data_task, save_and_report_task]
    validate_data_task >> save_and_report_task