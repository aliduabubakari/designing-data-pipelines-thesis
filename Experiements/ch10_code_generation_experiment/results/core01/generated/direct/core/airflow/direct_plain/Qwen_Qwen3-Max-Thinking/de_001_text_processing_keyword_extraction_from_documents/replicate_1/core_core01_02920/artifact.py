from datetime import datetime, timedelta
from pathlib import Path

from airflow import DAG
from airflow.operators.python import PythonOperator


def generate_documents():
    import pandas as pd
    import numpy as np

    output_path = Path("/tmp/airflow_processing/raw_documents.parquet")
    output_path.parent.mkdir(parents=True, exist_ok=True)

    # Generate synthetic documents
    np.random.seed(42)
    data = {
        "doc_id": range(100),
        "text": [
            " ".join(
                np.random.choice(["apple", "banana", "cherry", "date", "elderberry"], size=10)
            )
            for _ in range(100)
        ],
    }
    df = pd.DataFrame(data)
    df.to_parquet(output_path, index=False)


def explore_data():
    import pandas as pd

    input_path = Path("/tmp/airflow_processing/raw_documents.parquet")
    df = pd.read_parquet(input_path)
    print(f"Exploring raw data: {df.shape[0]} documents, columns: {list(df.columns)}")


def clean_data():
    import pandas as pd

    input_path = Path("/tmp/airflow_processing/raw_documents.parquet")
    output_path = Path("/tmp/airflow_processing/cleaned_documents.parquet")

    df = pd.read_parquet(input_path)
    # Simple cleaning: lowercase and strip
    df["text"] = df["text"].str.lower().str.strip()
    df.to_parquet(output_path, index=False)


def extract_features():
    import pandas as pd

    input_path = Path("/tmp/airflow_processing/cleaned_documents.parquet")
    output_path = Path("/tmp/airflow_processing/processed_documents.parquet")

    df = pd.read_parquet(input_path)
    # Simple feature: keyword count (example)
    df["keyword_count"] = df["text"].str.split().apply(len)
    df.to_parquet(output_path, index=False)


def validate_data(**context):
    import pandas as pd

    input_path = Path("/tmp/airflow_processing/processed_documents.parquet")
    df = pd.read_parquet(input_path)

    # Simple validation: ensure no negative counts
    validation_results = {
        "valid": bool((df["keyword_count"] >= 0).all()),
        "total_records": len(df),
    }
    context["ti"].xcom_push(key="validation_results", value=validation_results)


def save_and_report(**context):
    import pandas as pd
    from datetime import datetime

    input_path = Path("/tmp/airflow_processing/processed_documents.parquet")
    df = pd.read_parquet(input_path)

    validation_results = context["ti"].xcom_pull(
        task_ids="validate_data", key="validation_results"
    )

    # Add validation info to report
    df["is_valid"] = validation_results["valid"]
    timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
    output_path = Path(f"/tmp/airflow_processing/final_output_{timestamp}.csv")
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
    schedule_interval=None,
    catchup=False,
    description="Generate synthetic documents, clean, extract keywords, validate, and report.",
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

    # Set dependencies
    generate_documents_task >> [explore_data_task, clean_data_task]
    clean_data_task >> extract_features_task
    extract_features_task >> [validate_data_task, save_and_report_task]
    validate_data_task >> save_and_report_task