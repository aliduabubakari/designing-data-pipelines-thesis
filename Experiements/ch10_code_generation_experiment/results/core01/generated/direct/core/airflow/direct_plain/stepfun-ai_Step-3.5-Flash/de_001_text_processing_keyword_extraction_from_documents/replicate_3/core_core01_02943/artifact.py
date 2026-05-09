from datetime import timedelta
from pathlib import Path
import logging
import pandas as pd

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.utils.dates import days_ago

# Constants
PROCESSING_DIR = Path("/tmp/airflow_processing")
RAW_DOCUMENTS_PATH = PROCESSING_DIR / "raw_documents.parquet"
CLEANED_DOCUMENTS_PATH = PROCESSING_DIR / "cleaned_documents.parquet"
PROCESSED_DOCUMENTS_PATH = PROCESSING_DIR / "processed_documents.parquet"
FINAL_OUTPUT_PATTERN = PROCESSING_DIR / "final_output_*.csv"

# Default arguments
default_args = {
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
    "owner": "airflow",
    "depends_on_past": False,
    "email_on_failure": False,
    "email_on_retry": False,
}

def generate_documents(**context):
    """Generate synthetic document data and save as parquet."""
    logging.info("Generating synthetic documents...")
    PROCESSING_DIR.mkdir(parents=True, exist_ok=True)
    
    # Create sample synthetic data
    data = {
        "document_id": [1, 2, 3, 4, 5],
        "text": [
            "This is a sample document about machine learning.",
            "Airflow is a platform to programmatically author workflows.",
            "Keyword extraction helps identify important terms in text.",
            "Data cleaning is essential for accurate analysis.",
            "Python provides great libraries for text processing."
        ],
        "metadata": ["type_a", "type_b", "type_a", "type_c", "type_b"]
    }
    df = pd.DataFrame(data)
    df.to_parquet(RAW_DOCUMENTS_PATH, index=False)
    logging.info(f"Generated {len(df)} documents at {RAW_DOCUMENTS_PATH}")

def explore_data(**context):
    """Log exploration statistics of raw document data."""
    logging.info("Exploring raw document data...")
    if not RAW_DOCUMENTS_PATH.exists():
        raise FileNotFoundError(f"Raw documents not found at {RAW_DOCUMENTS_PATH}")
    
    df = pd.read_parquet(RAW_DOCUMENTS_PATH)
    logging.info(f"Raw dataset shape: {df.shape}")
    logging.info(f"Columns: {df.columns.tolist()}")
    logging.info(f"Sample data:\n{df.head()}")
    logging.info("Data exploration complete (analytical branch)")

def clean_data(**context):
    """Clean and standardize raw document data."""
    logging.info("Cleaning raw documents...")
    if not RAW_DOCUMENTS_PATH.exists():
        raise FileNotFoundError(f"Raw documents not found at {RAW_DOCUMENTS_PATH}")
    
    df = pd.read_parquet(RAW_DOCUMENTS_PATH)
    
    # Basic cleaning operations
    df_clean = df.copy()
    df_clean["text"] = df_clean["text"].str.strip()
    df_clean["text"] = df_clean["text"].str.lower()
    df_clean = df_clean.dropna(subset=["text", "document_id"])
    
    # Standardize metadata
    df_clean["metadata"] = df_clean["metadata"].str.upper()
    
    PROCESSING_DIR.mkdir(parents=True, exist_ok=True)
    df_clean.to_parquet(CLEANED_DOCUMENTS_PATH, index=False)
    logging.info(f"Cleaned {len(df_clean)} documents saved to {CLEANED_DOCUMENTS_PATH}")

def extract_features(**context):
    """Extract keyword features from cleaned dataset."""
    logging.info("Extracting features from cleaned documents...")
    if not CLEANED_DOCUMENTS_PATH.exists():
        raise FileNotFoundError(f"Cleaned documents not found at {CLEANED_DOCUMENTS_PATH}")
    
    df = pd.read_parquet(CLEANED_DOCUMENTS_PATH)
    
    # Basic feature engineering
    df_features = df.copy()
    df_features["text_length"] = df_features["text"].str.len()
    df_features["word_count"] = df_features["text"].str.split().str.len()
    df_features["has_airflow"] = df_features["text"].str.contains("airflow").astype(int)
    df_features["has_python"] = df_features["text"].str.contains("python").astype(int)
    
    PROCESSING_DIR.mkdir(parents=True, exist_ok=True)
    df_features.to_parquet(PROCESSED_DOCUMENTS_PATH, index=False)
    logging.info(f"Extracted features for {len(df_features)} documents saved to {PROCESSED_DOCUMENTS_PATH}")
    
    # Push processed path to XCom for downstream tasks
    context["ti"].xcom_push(key="processed_path", value=str(PROCESSED_DOCUMENTS_PATH))

def validate_data(**context):
    """Validate processed data against business rules."""
    logging.info("Validating processed data...")
    processed_path = context["ti"].xcom_pull(key="processed_path", task_ids="extract_features")
    
    if not processed_path:
        # Fallback if XCom not available
        processed_path = PROCESSED_DOCUMENTS_PATH
    
    if not Path(processed_path).exists():
        raise FileNotFoundError(f"Processed documents not found at {processed_path}")
    
    df = pd.read_parquet(processed_path)
    
    # Business rule validations
    validation_results = {
        "total_documents": len(df),
        "min_text_length": int(df["text_length"].min()),
        "max_text_length": int(df["text_length"].max()),
        "avg_word_count": float(df["word_count"].mean()),
        "has_airflow_docs": int(df["has_airflow"].sum()),
        "has_python_docs": int(df["has_python"].sum()),
        "validation_status": "PASS"
    }
    
    # Example validation rule: all documents must have text_length > 0
    if (df["text_length"] <= 0).any():
        validation_results["validation_status"] = "FAIL"
        validation_results["reason"] = "Found documents with zero text length"
    
    logging.info(f"Validation results: {validation_results}")
    
    # Push validation results to XCom
    context["ti"].xcom_push(key="validation_results", value=validation_results)

def save_and_report(**context):
    """Export final results and generate output report."""
    logging.info("Saving final results and generating report...")
    
    # Get validation results from XCom
    validation_results = context["ti"].xcom_pull(
        key="validation_results", 
        task_ids="validate_data"
    )
    
    processed_path = context["ti"].xcom_pull(
        key="processed_path", 
        task_ids="extract_features"
    )
    
    if not processed_path:
        processed_path = PROCESSED_DOCUMENTS_PATH
    
    if not Path(processed_path).exists():
        raise FileNotFoundError(f"Processed documents not found at {processed_path}")
    
    df = pd.read_parquet(processed_path)
    
    # Add validation summary to the data
    if validation_results:
        df["validation_status"] = validation_results.get("validation_status", "UNKNOWN")
        df["validation_reason"] = validation_results.get("reason", "")
    
    # Save final output with timestamp
    from datetime import datetime
    timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
    final_output_path = PROCESSING_DIR / f"final_output_{timestamp}.csv"
    
    PROCESSING_DIR.mkdir(parents=True, exist_ok=True)
    df.to_csv(final_output_path, index=False)
    
    logging.info(f"Final output saved to {final_output_path}")
    logging.info(f"Validation summary: {validation_results}")
    logging.info("Pipeline execution complete")

with DAG(
    dag_id="de_001_text_processing_keyword_extraction_from_documents",
    description="Keyword Extraction Pipeline: Generate, clean, process documents and produce final report",
    schedule_interval=None,
    catchup=False,
    default_args=default_args,
    start_date=days_ago(1),
    tags=["text_processing", "keyword_extraction", "batch"],
    doc_md="""
    ## Keyword Extraction Pipeline
    
    **Purpose**: Generate synthetic documents, clean and standardize them, extract keyword features, 
    validate the processed data, and produce a final report.
    
    **Topology**: fan_out_fan_in
    
    **Steps**:
    1. generate_documents → Creates synthetic document data
    2. explore_data → Analytical branch (logs statistics, no downstream dependencies)
    3. clean_data → Cleans and standardizes raw data
    4. extract_features → Extracts keyword features from cleaned data
    5. validate_data → Validates processed data against business rules
    6. save_and_report → Exports final results and generates report
    
    **Data Artifacts**:
    - Raw: `/tmp/airflow_processing/raw_documents.parquet`
    - Cleaned: `/tmp/airflow_processing/cleaned_documents.parquet`
    - Processed: `/tmp/airflow_processing/processed_documents.parquet`
    - Final: `/tmp/airflow_processing/final_output_*.csv`
    """
) as dag:

    # Define tasks
    t1 = PythonOperator(
        task_id="generate_documents",
        python_callable=generate_documents,
        provide_context=True,
    )

    t2 = PythonOperator(
        task_id="explore_data",
        python_callable=explore_data,
        provide_context=True,
    )

    t3 = PythonOperator(
        task_id="clean_data",
        python_callable=clean_data,
        provide_context=True,
    )

    t4 = PythonOperator(
        task_id="extract_features",
        python_callable=extract_features,
        provide_context=True,
    )

    t5 = PythonOperator(
        task_id="validate_data",
        python_callable=validate_data,
        provide_context=True,
    )

    t6 = PythonOperator(
        task_id="save_and_report",
        python_callable=save_and_report,
        provide_context=True,
    )

    # Define dependencies
    t1 >> [t2, t3]  # Fan-out: generate_documents → explore_data, clean_data
    t3 >> t4  # clean_data → extract_features
    t4 >> [t5, t6]  # extract_features → validate_data, save_and_report (parallel)
    t5 >> t6  # validate_data → save_and_report (fan-in)