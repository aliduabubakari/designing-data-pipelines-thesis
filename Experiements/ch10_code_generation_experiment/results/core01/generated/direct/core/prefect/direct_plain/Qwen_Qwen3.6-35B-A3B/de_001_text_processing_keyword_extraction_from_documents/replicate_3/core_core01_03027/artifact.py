import os
import pandas as pd
from pathlib import Path
from prefect import flow, task
from prefect.futures import gather
from datetime import timedelta

BASE_DIR = Path("/tmp/airflow_processing")

@task(retries=1, retry_delay=timedelta(minutes=5))
def generate_documents():
    BASE_DIR.mkdir(parents=True, exist_ok=True)
    raw_path = BASE_DIR / "raw_documents.parquet"
    df = pd.DataFrame({"doc_id": [1, 2, 3], "text": ["sample doc 1", "sample doc 2", "sample doc 3"]})
    df.to_parquet(raw_path)
    return str(raw_path)

@task(retries=1, retry_delay=timedelta(minutes=5))
def explore_data(raw_path: str):
    df = pd.read_parquet(raw_path)
    print(f"Explored {len(df)} documents.")
    return None

@task(retries=1, retry_delay=timedelta(minutes=5))
def clean_data(raw_path: str) -> str:
    df = pd.read_parquet(raw_path)
    df["text"] = df["text"].str.strip().str.lower()
    cleaned_path = BASE_DIR / "cleaned_documents.parquet"
    df.to_parquet(cleaned_path)
    return str(cleaned_path)

@task(retries=1, retry_delay=timedelta(minutes=5))
def extract_features(cleaned_path: str) -> str:
    df = pd.read_parquet(cleaned_path)
    df["keywords"] = df["text"].apply(lambda x: x.split())
    processed_path = BASE_DIR / "processed_documents.parquet"
    df.to_parquet(processed_path)
    return str(processed_path)

@task(retries=1, retry_delay=timedelta(minutes=5))
def validate_data(processed_path: str) -> dict:
    df = pd.read_parquet(processed_path)
    validation_results = {"valid_rows": len(df), "status": "passed"}
    print(f"Validation results: {validation_results}")
    return validation_results

@task(retries=1, retry_delay=timedelta(minutes=5))
def save_and_report(processed_path: str, validation_results: dict) -> str:
    df = pd.read_parquet(processed_path)
    report_path = BASE_DIR / "final_output_report.csv"
    df.to_csv(report_path, index=False)
    print(f"Report saved to {report_path}")
    return str(report_path)

@flow(name="keyword_extraction_pipeline")
def run_pipeline():
    # Schedule type: unknown. For deployment scheduling, configure via `prefect deployment create`
    # or use a cron expression in the deployment YAML.

    raw_path = generate_documents()

    explore_future = explore_data.submit(raw_path)
    clean_future = clean_data.submit(raw_path)

    await gather(explore_future, clean_future)

    cleaned_path = clean_future.result()
    processed_path = extract_features(cleaned_path)

    validation_results = validate_data(processed_path)
    save_and_report(processed_path, validation_results)

if __name__ == "__main__":
    run_pipeline()