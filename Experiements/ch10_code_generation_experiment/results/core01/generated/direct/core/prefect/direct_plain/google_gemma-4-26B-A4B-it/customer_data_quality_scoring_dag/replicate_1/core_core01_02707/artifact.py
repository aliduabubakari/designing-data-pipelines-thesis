import os
import pandas as pd
import numpy as np
import json
from datetime import timedelta
from prefect import flow, task

# Constants
BASE_DIR = "/tmp/airflow_dq_processing"
RAW_DATA_PATH = os.path.join(BASE_DIR, "raw_customers.parquet")
CLEANED_DATA_PATH = os.path.join(BASE_DIR, "cleaned_customers.parquet")
FINAL_DATA_PATH = os.path.join(BASE_DIR, "final_customers.parquet")

@task(retries=1, retry_delay_seconds=300)
def generate_synthetic_data(num_rows: int = 3500) -> str:
    """Generate synthetic customer records."""
    os.makedirs(BASE_DIR, exist_ok=True)
    data = {
        "customer_id": range(1, num_rows + 1),
        "name": [f"Customer_{i}" for i in range(num_rows)],
        "email": [f"user_{i}@example.com" for i in range(num_rows)],
        "age": np.random.randint(18, 90, size=num_rows),
        "signup_date": pd.to_datetime("2023-01-01") + pd.to_timedelta(np.random.randint(0, 365, size=num_rows), unit='D')
    }
    df = pd.DataFrame(data)
    df.to_parquet(RAW_DATA_PATH)
    return RAW_DATA_PATH

@task(retries=1, retry_delay_seconds=300)
def explore_raw_data(file_path: str):
    """Perform exploratory analysis on the raw customer data."""
    df = pd.read_parquet(file_path)
    print(f"Exploration Summary: {df.describe()}")
    print(f"Shape: {df.shape}")
    return True

@task(retries=1, retry_delay_seconds=300)
def clean_data(file_path: str) -> str:
    """Clean and standardize the raw customer dataset."""
    df = pd.read_parquet(file_path)
    # Simulate cleaning: remove duplicates and handle missing values
    df = df.drop_duplicates().dropna()
    df.to_parquet(CLEANED_DATA_PATH)
    return CLEANED_DATA_PATH

@task(retries=1, retry_delay_seconds=300)
def calculate_quality_score(file_path: str) -> dict:
    """Compute completeness, validity, and consistency scores for the cleaned data."""
    df = pd.read_parquet(file_path)
    # Mock scoring logic
    scores = {
        "completeness": 1.0,
        "validity": 0.98,
        "consistency": 0.95
    }
    return scores

@task(retries=1, retry_delay_seconds=300)
def feature_engineering(file_path: str) -> str:
    """Derive additional customer features from the cleaned data."""
    df = pd.read_parquet(file_path)
    # Mock feature engineering: age group
    df['age_group'] = pd.cut(df['age'], bins=[0, 18, 35, 60, 100], labels=['Minor', 'Young Adult', 'Adult', 'Senior'])
    df.to_parquet(FINAL_DATA_PATH)
    return FINAL_DATA_PATH

@task(retries=1, retry_delay_seconds=300)
def save_and_report(dq_scores: dict, final_data_path: str):
    """Save final outputs and produce a data-quality report."""
    # Load final data to export CSV
    df_final = pd.read_parquet(final_data_path)
    csv_path = os.path.join(BASE_DIR, "cleaned_customers_export.csv")
    df_final.to_csv(csv_path, index=False)
    
    # Save quality report
    report_path = os.path.join(BASE_DIR, "dq_report.json")
    with open(report_path, 'w') as f:
        json.dump(dq_scores, f)
    
    print(f"Pipeline complete. CSV: {csv_path}, Report: {report_path}")
    return csv_path, report_path

@flow(name="customer_dq_scoring_pipeline")
def customer_dq_scoring_pipeline():
    """
    Orchestrates the Customer Data Quality Scoring Pipeline.
    Topology: fan_out_fan_in
    """
    # 1. Entry Point
    raw_data_file = generate_synthetic_data(num_rows=3500)

    # 2. Branching: Exploration (Side branch) and Cleaning (Main path)
    # We use .submit() to allow the exploration to run in parallel with cleaning
    explore_future = explore_raw_data.submit(raw_data_file)
    
    cleaned_data_file = clean_data(raw_data_file)

    # 3. Fan-out: Parallel processing of cleaned data
    # calculate_quality_score and feature_engineering run in parallel
    score_future = calculate_quality_score.submit(cleaned_data_file)
    features_future = feature_engineering.submit(cleaned_data_file)

    # 4. Fan-in: Wait for both parallel tasks to complete before saving/reporting
    dq_scores = score_future.result()
    final_data_file = features_future.result()

    # 5. Final Step
    save_and_report(dq_scores, final_data_file)
    
    # Ensure exploration is also accounted for
    explore_future.result()

if __name__ == "__main__":
    # Note: To schedule this flow, use Prefect deployments:
    # prefect deployment build customer_dq_scoring_pipeline.py:customer_dq_scoring_pipeline -n batch-run
    customer_dq_scoring_pipeline()