import os
import pandas as pd
import numpy as np
import json
from prefect import flow, task

# Constants for filesystem paths
BASE_DIR = "/tmp/airflow_dq_processing"
RAW_DATA_PATH = os.path.join(BASE_DIR, "raw_customers.parquet")
CLEANED_DATA_PATH = os.path.join(BASE_DIR, "cleaned_customers.parquet")
FINAL_DATA_PATH = os.path.join(BASE_DIR, "final_customers.parquet")
CSV_EXPORT_PATH = os.path.join(BASE_DIR, "cleaned_customers_export.csv")
REPORT_PATH = os.path.join(BASE_DIR, "dq_report.json")

@task(retries=1, retry_delay_seconds=300)
def generate_synthetic_data(num_rows=3500):
    """Generate synthetic customer records."""
    os.makedirs(BASE_DIR, exist_ok=True)
    df = pd.DataFrame({
        "customer_id": range(num_rows),
        "name": [f"Customer_{i}" for i in range(num_rows)],
        "email": [f"user_{i}@example.com" if i % 10 != 0 else None for i in range(num_rows)],
        "age": np.random.randint(18, 90, size=num_rows),
        "signup_date": pd.date_range(start="2020-01-01", periods=num_rows, freq="H")
    })
    df.to_parquet(RAW_DATA_PATH)
    return RAW_DATA_PATH

@task(retries=1, retry_delay_seconds=300)
def explore_raw_data(file_path):
    """Perform exploratory analysis on the raw customer data."""
    df = pd.read_parquet(file_path)
    print(f"Exploratory Analysis:\n{df.describe()}\n\nMissing values:\n{df.isnull().sum()}")
    return None

@task(retries=1, retry_delay_seconds=300)
def clean_data(file_path):
    """Clean and standardize the raw customer dataset."""
    df = pd.read_parquet(file_path)
    # Simple cleaning: fill missing emails and ensure types
    df["email"] = df["email"].fillna("unknown@example.com")
    df.to_parquet(CLEANED_DATA_PATH)
    return CLEANED_DATA_PATH

@task(retries=1, retry_delay_seconds=300)
def calculate_quality_score(file_path):
    """Compute completeness, validity, and consistency scores for the cleaned data."""
    df = pd.read_parquet(file_path)
    # Mock scoring logic
    completeness = df.notnull().mean().mean()
    validity = 0.95  # Mock constant
    consistency = 0.98  # Mock constant
    dq_scores = {
        "completeness": float(completeness),
        "validity": validity,
        "consistency": consistency,
        "overall_score": (completeness + validity + consistency) / 3
    }
    return dq_scores

@task(retries=1, retry_delay_seconds=300)
def feature_engineering(file_path):
    """Derive additional customer features from the cleaned data."""
    df = pd.read_parquet(file_path)
    # Mock feature engineering: create age group
    df["age_group"] = pd.cut(df["age"], bins=[0, 30, 60, 120], labels=["Young", "Adult", "Senior"])
    df.to_parquet(FINAL_DATA_PATH)
    return FINAL_DATA_PATH

@task(retries=1, retry_delay_seconds=300)
def save_and_report(dq_scores, final_data_path):
    """Save final outputs and produce a data-quality report."""
    # Save final data to CSV
    df = pd.read_parquet(final_data_path)
    df.to_csv(CSV_EXPORT_PATH, index=False)
    
    # Save DQ report to JSON
    with open(REPORT_PATH, "w") as f:
        json.dump(dq_scores, f, indent=4)
    
    return {"csv_path": CSV_EXPORT_PATH, "report_path": REPORT_PATH}

@flow(name="customer_dq_scoring_pipeline")
def customer_data_quality_scoring_dag():
    """
    Orchestration flow for Customer Data Quality Scoring.
    Topology: Fan-out (Clean -> Score/Feature) and Fan-in (Score/Feature -> Save).
    """
    # Entry point
    raw_path = generate_synthetic_data()
    
    # Side branch: Exploration
    explore_raw_data.submit(raw_path)
    
    # Main pipeline
    cleaned_path = clean_data(raw_path)
    
    # Fan-out: Parallel execution of scoring and feature engineering
    score_future = calculate_quality_score.submit(cleaned_path)
    feature_future = feature_engineering.submit(cleaned_path)
    
    # Fan-in: Wait for both to complete before reporting
    dq_scores = score_future.result()
    final_path = feature_future.result()
    
    save_and_report(dq_scores, final_path)

if __name__ == "__main__":
    # To schedule this flow, create a deployment:
    # prefect deployment build customer_data_quality_scoring_pipeline:customer_data_quality_scoring_dag
    # prefect deployment run 'customer_data_quality_scoring_pipeline/customer_data_quality_scoring_dag'
    customer_data_quality_scoring_dag()