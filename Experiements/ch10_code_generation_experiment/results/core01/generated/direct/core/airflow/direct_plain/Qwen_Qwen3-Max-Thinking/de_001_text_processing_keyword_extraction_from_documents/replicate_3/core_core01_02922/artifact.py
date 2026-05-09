from datetime import datetime, timedelta
from pathlib import Path

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.sensors.filesystem import FileSensor

# Default arguments for all tasks
default_args = {
    "owner": "data_engineering",
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
    "start_date": datetime(2023, 1, 1),
}

# Processing directory
PROCESSING_DIR = Path("/tmp/airflow_processing")
PROCESSING_DIR.mkdir(parents=True, exist_ok=True)

# File paths
RAW_DOC_PATH = PROCESSING_DIR / "raw_documents.parquet"
CLEANED_DOC_PATH = PROCESSING_DIR / "cleaned_documents.parquet"
PROCESSED_DOC_PATH = PROCESSING_DIR / "processed_documents.parquet"
FINAL_OUTPUT_GLOB = "final_output_*.csv"


def generate_documents_callable():
    import pandas as pd
    # Simulate synthetic document generation
    df = pd.DataFrame({
        "doc_id": range(100),
        "text": [f"Sample document {i} with some keywords." for i in range(100)]
    })
    df.to_parquet(RAW_DOC_PATH)


def explore_data_callable():
    import pandas as pd
    df = pd.read_parquet(RAW_DOC_PATH)
    print(f"Exploring raw data: {df.shape[0]} documents")


def clean_data_callable():
    import pandas as pd
    df = pd.read_parquet(RAW_DOC_PATH)
    # Simple cleaning: lowercase and strip
    df["text_clean"] = df["text"].str.lower().str.strip()
    df.to_parquet(CLEANED_DOC_PATH)


def extract_features_callable():
    import pandas as pd
    df = pd.read_parquet(CLEANED_DOC_PATH)
    # Dummy feature extraction: count words
    df["word_count"] = df["text_clean"].str.split().str.len()
    df.to_parquet(PROCESSED_DOC_PATH)


def validate_data_callable(**context):
    import pandas as pd
    df = pd.read_parquet(PROCESSED_DOC_PATH)
    validation_results = {
        "total_records": len(df),
        "min_word_count": df["word_count"].min(),
        "max_word_count": df["word_count"].max(),
    }
    context["ti"].xcom_push(key="validation_results", value=validation_results)


def save_and_report_callable(**context):
    import pandas as pd
    from datetime import datetime
    df = pd.read_parquet(PROCESSED_DOC_PATH)
    validation_results = context["ti"].xcom_pull(
        key="validation_results", task_ids="validate_data"
    )
    # Add validation metadata
    df["validation_total"] = validation_results["total_records"]
    timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
    output_path = PROCESSING_DIR / f"final_output_{timestamp}.csv"
    df.to_csv(output_path, index=False)


with DAG(
    dag_id="keyword_extraction_pipeline",
    default_args=default_args,
    schedule_interval=None,  # Schedule unspecified
    catchup=False,  # Assumed based on typical batch pipelines
    tags=["text_processing", "keyword_extraction"],
) as dag:

    # Task 1: Generate synthetic documents
    generate_documents = PythonOperator(
        task_id="generate_documents",
        python_callable=generate_documents_callable,
    )

    # Task 2: Explore raw data (runs in parallel with clean_data)
    explore_data = PythonOperator(
        task_id="explore_data",
        python_callable=explore_data_callable,
    )

    # Task 3: Clean data
    clean_data = PythonOperator(
        task_id="clean_data",
        python_callable=clean_data_callable,
    )

    # Task 4: Extract features
    extract_features = PythonOperator(
        task_id="extract_features",
        python_callable=extract_features_callable,
    )

    # Task 5: Validate data
    validate_data = PythonOperator(
        task_id="validate_data",
        python_callable=validate_data_callable,
    )

    # Task 6: Save and report
    save_and_report = PythonOperator(
        task_id="save_and_report",
        python_callable=save_and_report_callable,
    )

    # Set dependencies
    generate_documents >> [explore_data, clean_data]
    clean_data >> extract_features
    extract_features >> [validate_data, save_and_report]
    validate_data >> save_and_report