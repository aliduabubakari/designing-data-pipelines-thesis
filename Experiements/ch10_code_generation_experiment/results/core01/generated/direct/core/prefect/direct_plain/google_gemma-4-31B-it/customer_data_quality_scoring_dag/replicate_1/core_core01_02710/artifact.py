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
def explore_raw_data(raw_path):
    """Perform exploratory analysis on the raw customer data."""
    df = pd.read_parquet(raw_path)
    print(f"Exploratory Analysis:\n{df.describe()}\n\nNull counts:\n{df.isnull().sum()}")
    return None

@task(retries=1, retry_delay_seconds=300)
def clean_data(raw_path):
    """Clean and standardize the raw customer dataset."""
    df = pd.read_parquet(raw_path)
    # Simple cleaning: fill missing emails and ensure types
    df["email"] = df["email"].fillna("unknown@example.com")
    df.to_parquet(CLEANED_DATA_PATH)
    return CLEANED_DATA_PATH

@task(retries=1, retry_delay_seconds=300)
def calculate_quality_score(cleaned_path):
    """Compute completeness, validity, and consistency scores for the cleaned data."""
    df = pd.read_parquet(cleaned_path)
    # Mock scoring logic
    completeness = (df.notnull().sum().sum()) / (df.shape[0] * df.shape[1])
    dq_scores = {
        "completeness": completeness,
        "validity": 0.95,
        "consistency": 0.98,
        "overall_score": (completeness + 0.95 + 0.98) / 3
    }
    return dq_scores

@task(retries=1, retry_delay_seconds=300)
def feature_engineering(cleaned_path):
    """Derive additional customer features from the cleaned data."""
    df = pd.read_parquet(cleaned_path)
    # Mock feature engineering: create age group
    df["age_group"] = pd.cut(df["age"], bins=[0, 30, 60, 100], labels=["Young", "Adult", "Senior"])
    df.to_parquet(FINAL_DATA_PATH)
    return FINAL_DATA_PATH

@task(retries=1, retry_delay_seconds=300)
def save_and_report(dq_scores, final_path):
    """Save final outputs and produce a data-quality report."""
    # Save final data as CSV
    df = pd.read_parquet(final_path)
    csv_path = os.path.join(BASE_DIR, "cleaned_customers_export.csv")
    df.to_csv(csv_path, index=False)
    
    # Save DQ report as JSON
    report_path = os.path.join(BASE_DIR, "dq_report.json")
    with open(report_path, "w") as f:
        json.dump(dq_scores, f, indent=4)
    
    return {"csv_output": csv_path, "report_output": report_path}

@flow(name="customer_dq_scoring_pipeline")
def customer_data_quality_scoring_dag():
    # 1. Entry point
    raw_path = generate_synthetic_data()
    
    # 2. Parallel branch: Exploration (side branch) and Cleaning
    # explore_raw_data is observational and doesn't block the main pipeline
    explore_raw_data.submit(raw_path)
    
    # 3. Main pipeline path
    cleaned_path = clean_data(raw_path)
    
    # 4. Fan-out: Quality Scoring and Feature Engineering
    # Using .submit() for parallelism
    future_scores = calculate_quality_score.submit(cleaned_path)
    future_features = feature_engineering.submit(cleaned_path)
    
    # 5. Fan-in: Gather results for final reporting
    dq_scores = future_scores.result()
    final_path = future_features.result()
    
    save_and_report(dq_scores, final_path)

if __name__ == "__main__":
    # To schedule this flow, create a deployment:
    # prefect deployment describe customer_dq_scoring_pipeline
    # Or use: flow.serve(cron="0 0 * * *") for daily execution
    customer_data_quality_scoring_dag()