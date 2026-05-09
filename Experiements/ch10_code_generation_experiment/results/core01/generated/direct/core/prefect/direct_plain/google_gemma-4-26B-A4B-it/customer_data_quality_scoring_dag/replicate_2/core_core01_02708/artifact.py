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
REPORT_PATH_TEMPLATE = os.path.join(BASE_DIR, "dq_report_{}.json")
CSV_EXPORT_TEMPLATE = os.path.join(BASE_DIR, "cleaned_customers_{}.csv")

@task(retries=1, retry_delay_seconds=300)
def generate_synthetic_data(num_rows: int = 3500) -> str:
    """Generate synthetic customer records."""
    os.makedirs(BASE_DIR, exist_ok=True)
    data = {
        "customer_id": range(1, num_rows + 1),
        "name": [f"Customer_{i}" for i in range(num_rows)],
        "email": [f"user_{i}@example.com" for i in range(num_rows)],
        "age": np.random.randint(18, 90, size=num_rows),
        "signup_date": pd.date_range(start="2020-01-01", periods=num_rows, freq="H"),
        "is_active": np.random.choice([True, False], size=num_rows)
    }
    df = pd.DataFrame(data)
    # Introduce some "dirty" data for cleaning step
    df.loc[0:10, "email"] = np.nan
    df.loc[11:20, "age"] = -1
    
    df.to_parquet(RAW_DATA_PATH)
    return RAW_DATA_PATH

@task(retries=1, retry_delay_seconds=300)
def explore_raw_data(file_path: str):
    """Perform exploratory analysis on the raw customer data."""
    df = pd.read_parquet(file_path)
    print(f"Exploration Summary: {df.describe()}")
    print(f"Missing values:\n{df.isnull().sum()}")
    return None

@task(retries=1, retry_delay_seconds=300)
def clean_data(file_path: str) -> str:
    """Clean and standardize the raw customer dataset."""
    df = pd.read_parquet(file_path)
    
    # Basic cleaning logic
    df["email"] = df["email"].fillna("unknown@example.com")
    df["age"] = df["age"].apply(lambda x: x if x > 0 else 25)
    
    df.to_parquet(CLEANED_DATA_PATH)
    return CLEANED_DATA_PATH

@task(retries=1, retry_delay_seconds=300)
def calculate_quality_score(file_path: str) -> dict:
    """Compute completeness, validity, and consistency scores."""
    df = pd.read_parquet(file_path)
    
    completeness = (1 - (df.isnull().sum().sum() / df.size)) * 100
    validity = 100.0  # Placeholder for complex validation logic
    consistency = 100.0 # Placeholder for cross-field validation
    
    dq_scores = {
        "completeness": completeness,
        "validity": validity,
        "consistency": consistency,
        "overall_score": (completeness + validity + consistency) / 3
    }
    return dq_scores

@task(retries=1, retry_delay_seconds=300)
def feature_engineering(file_path: str) -> str:
    """Derive additional customer features from the cleaned data."""
    df = pd.read_parquet(file_path)
    
    # Feature: customer_age_group
    bins = [0, 18, 35, 50, 65, 120]
    labels = ['Minor', 'Young Adult', 'Adult', 'Middle Aged', 'Senior']
    df['age_group'] = pd.cut(df['age'], bins=bins, labels=labels)
    
    # Feature: is_new_customer (dummy logic)
    df['is_new_customer'] = df['signup_date'] > (pd.Timestamp.now() - pd.Timedelta(days=365))
    
    df.to_parquet(FINAL_DATA_PATH)
    return FINAL_DATA_PATH

@task(retries=1, retry_delay_seconds=300)
def save_and_report(dq_scores: dict, final_data_path: str):
    """Save final outputs and produce a data-quality report."""
    # Load final data to export CSV
    df_final = pd.read_parquet(final_data_path)
    df_cleaned = pd.read_parquet(CLEANED_DATA_PATH)
    
    timestamp = pd.Timestamp.now().strftime("%Y%m%d_%H%M%S")
    
    # Save CSV export of cleaned data
    csv_path = CSV_EXPORT_TEMPLATE.format(timestamp)
    df_cleaned.to_csv(csv_path, index=False)
    
    # Save JSON quality report
    report_path = REPORT_PATH_TEMPLATE.format(timestamp)
    with open(report_path, 'w') as f:
        json.dump(dq_scores, f, indent=4)
        
    print(f"Pipeline complete. Report: {report_path}, CSV: {csv_path}")
    return report_path

@flow(name="customer_dq_scoring_pipeline")
def customer_dq_scoring_pipeline():
    """
    Orchestrates the Customer Data Quality Scoring Pipeline.
    Note: Deployment scheduling (e.g., Cron or Interval) should be configured 
    via Prefect Cloud/Server deployment commands.
    """
    # 1. Entry Point
    raw_data_file = generate_synthetic_data(num_rows=3500)
    
    # 2. Branching: Exploration (Side branch) and Cleaning (Main path)
    explore_raw_data.submit(raw_data_file)
    cleaned_data_file = clean_data(raw_data_file)
    
    # 3. Fan-out: Parallel processing of cleaned data
    # Task 4 and Task 5 run in parallel
    dq_scores_future = calculate_quality_score.submit(cleaned_data_file)
    final_data_future = feature_engineering.submit(cleaned_data_file)
    
    # 4. Fan-in: Wait for both parallel tasks to complete before reporting
    dq_scores = dq_scores_future.result()
    final_data_path = final_data_future.result()
    
    # 5. Final Step
    save_and_report(dq_scores, final_data_path)

if __name__ == "__main__":
    customer_dq_scoring_pipeline()