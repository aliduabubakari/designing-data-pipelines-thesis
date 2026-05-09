from datetime import datetime, timedelta
from pathlib import Path

from airflow import DAG
from airflow.operators.python import PythonOperator


def generate_documents():
    import pandas as pd
    import os

    output_path = "/tmp/airflow_processing/raw_documents.parquet"
    os.makedirs(os.path.dirname(output_path), exist_ok=True)

    # Generate synthetic documents
    df = pd.DataFrame({
        "doc_id": range(1, 101),
        "text": [f"This is a synthetic document number {i}." for i in range(1, 101)]
    })
    df.to_parquet(output_path, index=False)


def explore_data():
    import pandas as pd

    raw_path = "/tmp/airflow_processing/raw_documents.parquet"
    df = pd.read_parquet(raw_path)
    print(f"Exploring raw data: {df.shape[0]} documents loaded.")


def clean_data():
    import pandas as pd
    import os

    raw_path = "/tmp/airflow_processing/raw_documents.parquet"
    cleaned_path = "/tmp/airflow_processing/cleaned_documents.parquet"
    os.makedirs(os.path.dirname(cleaned_path), exist_ok=True)

    df = pd.read_parquet(raw_path)
    # Simple cleaning: lowercase text
    df["text_clean"] = df["text"].str.lower()
    df.to_parquet(cleaned_path, index=False)


def extract_features():
    import pandas as pd
    import os

    cleaned_path = "/tmp/airflow_processing/cleaned_documents.parquet"
    processed_path = "/tmp/airflow_processing/processed_documents.parquet"
    os.makedirs(os.path.dirname(processed_path), exist_ok=True)

    df = pd.read_parquet(cleaned_path)
    # Simple feature: word count
    df["word_count"] = df["text_clean"].str.split().str.len()
    df.to_parquet(processed_path, index=False)


def validate_data(**context):
    import pandas as pd

    processed_path = "/tmp/airflow_processing/processed_documents.parquet"
    df = pd.read_parquet(processed_path)

    # Basic validation: ensure no negative word counts
    validation_results = {
        "valid": bool((df["word_count"] >= 0).all()),
        "total_records": len(df),
        "min_word_count": int(df["word_count"].min()),
        "max_word_count": int(df["word_count"].max())
    }
    context["ti"].xcom_push(key="validation_results", value=validation_results)


def save_and_report(**context):
    import pandas as pd
    import os
    from datetime import datetime

    processed_path = "/tmp/airflow_processing/processed_documents.parquet"
    df = pd.read_parquet(processed_path)
    validation_results = context["ti"].xcom_pull(key="validation_results", task_ids="validate_data")

    # Add validation info to report
    df["is_valid"] = validation_results["valid"]
    df["validation_summary"] = str(validation_results)

    output_dir = "/tmp/airflow_processing"
    timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
    output_path = os.path.join(output_dir, f"final_output_{timestamp}.csv")
    df.to_csv(output_path, index=False)


default_args = {
    "owner": "data_engineering",
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
    "start_date": datetime(2023, 1, 1),
}

with DAG(
    dag_id="keyword_extraction_pipeline",
    default_args=default_args,
    description="Generate synthetic documents, clean and standardize them, extract keyword features, validate the processed data, and produce a final report.",
    schedule_interval=None,
    catchup=False,
    tags=["text_processing", "keyword_extraction"],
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