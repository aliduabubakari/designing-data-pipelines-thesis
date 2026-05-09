from __future__ import annotations

import os
import pandas as pd
from datetime import datetime, timedelta

from airflow.models.dag import DAG
from airflow.operators.python import PythonOperator
from airflow.utils.task_group import TaskGroup

# Default arguments for the DAG
default_args = {
    "owner": "airflow",
    "depends_on_past": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
    "start_date": datetime(2024, 1, 1),
}

# Constants
PROCESSING_DIR = "/tmp/airflow_processing"
RAW_DOCUMENTS_PATH = os.path.join(PROCESSING_DIR, "raw_documents.parquet")
CLEANED_DOCUMENTS_PATH = os.path.join(PROCESSING_DIR, "cleaned_documents.parquet")
PROCESSED_DOCUMENTS_PATH = os.path.join(PROCESSING_DIR, "processed_documents.parquet")
FINAL_OUTPUT_PATTERN = os.path.join(PROCESSING_DIR, "final_output_*.csv")


def generate_documents():
    """Generate synthetic document data."""
    os.makedirs(PROCESSING_DIR, exist_ok=True)
    
    # Generate sample documents
    documents = [
        {"id": 1, "text": "Machine learning is a subset of artificial intelligence", "source": "tech"},
        {"id": 2, "text": "Natural language processing helps computers understand text", "source": "tech"},
        {"id": 3, "text": "Data science combines statistics, programming, and domain knowledge", "source": "tech"},
        {"id": 4, "text": "Deep learning uses neural networks with multiple layers", "source": "tech"},
        {"id": 5, "text": "Python is popular for data analysis and machine learning", "source": "tech"},
    ]
    
    df = pd.DataFrame(documents)
    df.to_parquet(RAW_DOCUMENTS_PATH, index=False)
    print(f"Generated {len(df)} synthetic documents and saved to {RAW_DOCUMENTS_PATH}")


def explore_data():
    """Log exploration statistics of the raw document data."""
    if not os.path.exists(RAW_DOCUMENTS_PATH):
        raise FileNotFoundError(f"Raw documents file not found: {RAW_DOCUMENTS_PATH}")
    
    df = pd.read_parquet(RAW_DOCUMENTS_PATH)
    
    print("=== Data Exploration Statistics ===")
    print(f"Total documents: {len(df)}")
    print(f"Columns: {list(df.columns)}")
    print(f"Sources: {df['source'].value_counts().to_dict()}")
    print(f"Average text length: {df['text'].str.len().mean():.2f}")
    print("Sample documents:")
    for idx, row in df.head(3).iterrows():
        print(f"  ID {row['id']}: {row['text'][:50]}...")


def clean_data():
    """Clean and standardize the raw document data."""
    if not os.path.exists(RAW_DOCUMENTS_PATH):
        raise FileNotFoundError(f"Raw documents file not found: {RAW_DOCUMENTS_PATH}")
    
    df = pd.read_parquet(RAW_DOCUMENTS_PATH)
    
    # Clean text: lowercase, remove extra whitespace
    df['text'] = df['text'].str.lower().str.strip()
    df['text'] = df['text'].str.replace(r'\s+', ' ', regex=True)
    
    # Remove duplicates
    original_count = len(df)
    df = df.drop_duplicates(subset=['text'], keep='first')
    removed_count = original_count - len(df)
    
    # Add word count
    df['word_count'] = df['text'].str.split().str.len()
    
    df.to_parquet(CLEANED_DOCUMENTS_PATH, index=False)
    print(f"Cleaned data: removed {removed_count} duplicates, saved {len(df)} documents to {CLEANED_DOCUMENTS_PATH}")


def extract_features():
    """Extract keyword features and related document metrics from the cleaned dataset."""
    if not os.path.exists(CLEANED_DOCUMENTS_PATH):
        raise FileNotFoundError(f"Cleaned documents file not found: {CLEANED_DOCUMENTS_PATH}")
    
    df = pd.read_parquet(CLEANED_DOCUMENTS_PATH)
    
    # Extract simple keyword features
    tech_keywords = ['machine', 'learning', 'artificial', 'intelligence', 'data', 'science', 
                    'python', 'neural', 'networks', 'deep', 'natural', 'language', 'processing']
    
    for keyword in tech_keywords:
        df[f'has_{keyword}'] = df['text'].str.contains(keyword, regex=False).astype(int)
    
    # Calculate keyword density
    df['keyword_density'] = df[[f'has_{kw}' for kw in tech_keywords]].sum(axis=1) / df['word_count']
    
    # Add complexity score (simple heuristic)
    df['complexity_score'] = df['word_count'] * 0.1 + df['keyword_density'] * 10
    
    df.to_parquet(PROCESSED_DOCUMENTS_PATH, index=False)
    print(f"Extracted features for {len(df)} documents, saved to {PROCESSED_DOCUMENTS_PATH}")


def validate_data():
    """Validate processed data against business rules."""
    if not os.path.exists(PROCESSED_DOCUMENTS_PATH):
        raise FileNotFoundError(f"Processed documents file not found: {PROCESSED_DOCUMENTS_PATH}")
    
    df = pd.read_parquet(PROCESSED_DOCUMENTS_PATH)
    
    validation_results = {
        "total_records": len(df),
        "valid_records": 0,
        "issues": []
    }
    
    # Validation rules
    if df['word_count'].min() < 5:
        validation_results["issues"].append("Documents with less than 5 words found")
    
    if df['keyword_density'].max() > 0.5:
        validation_results["issues"].append("Documents with unusually high keyword density found")
    
    if df['complexity_score'].isnull().any():
        validation_results["issues"].append("Null complexity scores found")
    
    validation_results["valid_records"] = validation_results["total_records"] - len(validation_results["issues"])
    
    # Store validation results in XCom
    return validation_results


def save_and_report(ti):
    """Export final results and generate the output report."""
    if not os.path.exists(PROCESSED_DOCUMENTS_PATH):
        raise FileNotFoundError(f"Processed documents file not found: {PROCESSED_DOCUMENTS_PATH}")
    
    # Get validation results from XCom
    validation_results = ti.xcom_pull(task_ids="validate_data")
    if not validation_results:
        validation_results = {"total_records": 0, "valid_records": 0, "issues": []}
    
    df = pd.read_parquet(PROCESSED_DOCUMENTS_PATH)
    
    # Create final report
    report_data = {
        "timestamp": datetime.now().isoformat(),
        "total_documents": len(df),
        "average_word_count": df['word_count'].mean(),
        "average_complexity": df['complexity_score'].mean(),
        "validation_passed": validation_results["valid_records"],
        "validation_issues": len(validation_results["issues"]),
    }
    
    # Save processed data to CSV
    output_csv = os.path.join(PROCESSING_DIR, f"final_output_{datetime.now().strftime('%Y%m%d_%H%M%S')}.csv")
    df.to_csv(output_csv, index=False)
    
    # Save summary report
    report_csv = os.path.join(PROCESSING_DIR, f"summary_report_{datetime.now().strftime('%Y%m%d_%H%M%S')}.csv")
    pd.DataFrame([report_data]).to_csv(report_csv, index=False)
    
    print(f"Final output saved to {output_csv}")
    print(f"Summary report saved to {report_csv}")
    print(f"Report summary: {report_data}")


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