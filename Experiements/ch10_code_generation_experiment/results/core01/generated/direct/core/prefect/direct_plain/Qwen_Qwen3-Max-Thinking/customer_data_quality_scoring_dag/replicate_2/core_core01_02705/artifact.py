from prefect import flow, task
import pandas as pd
import numpy as np
import os
import json
from datetime import datetime


@task(retries=1, retry_delay_seconds=300)
def generate_synthetic_data():
    """Generate synthetic customer records and save to raw_customers.parquet."""
    num_rows = 3500
    data = {
        "customer_id": range(1, num_rows + 1),
        "name": [f"Customer_{i}" for i in range(1, num_rows + 1)],
        "email": [f"customer{i}@example.com" for i in range(1, num_rows + 1)],
        "age": np.random.randint(18, 80, size=num_rows),
        "signup_date": pd.date_range(start="2020-01-01", periods=num_rows, freq="D"),
    }
    df = pd.DataFrame(data)
    output_path = "/tmp/airflow_dq_processing/raw_customers.parquet"
    os.makedirs(os.path.dirname(output_path), exist_ok=True)
    df.to_parquet(output_path, index=False)
    return output_path


@task(retries=1, retry_delay_seconds=300)
def explore_raw_data(raw_data_path: str):
    """Perform exploratory analysis on raw customer data (no output)."""
    df = pd.read_parquet(raw_data_path)
    # Example exploration: log basic info
    print(f"Raw data shape: {df.shape}")
    print(f"Columns: {list(df.columns)}")
    print(f"Missing values:\n{df.isnull().sum()}")


@task(retries=1, retry_delay_seconds=300)
def clean_data(raw_data_path: str):
    """Clean and standardize raw customer data."""
    df = pd.read_parquet(raw_data_path)
    # Basic cleaning: drop duplicates, handle missing emails
    df = df.drop_duplicates(subset=["customer_id"])
    df["email"] = df["email"].fillna("unknown@example.com")
    df["age"] = df["age"].clip(lower=0, upper=120)
    cleaned_path = "/tmp/airflow_dq_processing/cleaned_customers.parquet"
    df.to_parquet(cleaned_path, index=False)
    return cleaned_path


@task(retries=1, retry_delay_seconds=300)
def calculate_quality_score(cleaned_data_path: str):
    """Compute data quality scores (completeness, validity, consistency)."""
    df = pd.read_parquet(cleaned_data_path)
    total = len(df)
    completeness = 1.0 - (df.isnull().sum().sum() / (total * len(df.columns)))
    validity = (df["age"] >= 0).mean()  # Simple validity check
    consistency = (df["email"].str.contains("@")).mean()  # Basic email format
    dq_scores = {
        "completeness": float(completeness),
        "validity": float(validity),
        "consistency": float(consistency),
        "overall": float((completeness + validity + consistency) / 3),
    }
    return dq_scores


@task(retries=1, retry_delay_seconds=300)
def feature_engineering(cleaned_data_path: str):
    """Derive additional customer features."""
    df = pd.read_parquet(cleaned_data_path)
    df["age_group"] = pd.cut(df["age"], bins=[0, 30, 50, 100], labels=["young", "middle", "senior"])
    df["signup_year"] = df["signup_date"].dt.year
    final_path = "/tmp/airflow_dq_processing/final_customers.parquet"
    df.to_parquet(final_path, index=False)
    return final_path


@task(retries=1, retry_delay_seconds=300)
def save_and_report(dq_scores: dict, final_data_path: str):
    """Save final outputs and generate a data-quality report."""
    # Save CSV export
    df = pd.read_parquet(final_data_path)
    timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
    csv_path = f"/tmp/airflow_dq_processing/cleaned_customers_{timestamp}.csv"
    df.to_csv(csv_path, index=False)

    # Save quality report
    report_path = f"/tmp/airflow_dq_processing/dq_report_{timestamp}.json"
    with open(report_path, "w") as f:
        json.dump(dq_scores, f, indent=2)

    return csv_path, report_path


@flow(name="customer_dq_scoring_pipeline")
def customer_dq_scoring_pipeline():
    raw_path = generate_synthetic_data()
    
    # Exploratory branch (runs in parallel with cleaning)
    explore_raw_data.submit(raw_path)
    
    # Main processing branch
    cleaned_path = clean_data(raw_path)
    
    # Fan-out: quality scoring and feature engineering in parallel
    dq_scores_future = calculate_quality_score.submit(cleaned_path)
    final_path_future = feature_engineering.submit(cleaned_path)
    
    # Fan-in: gather results and save/report
    dq_scores = dq_scores_future.result()
    final_path = final_path_future.result()
    save_and_report(dq_scores, final_path)


if __name__ == "__main__":
    # Note: If scheduling is required, deploy this flow with a schedule via Prefect Orion API or CLI.
    customer_dq_scoring_pipeline()