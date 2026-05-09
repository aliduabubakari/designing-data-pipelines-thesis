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
        "email": [f"customer_{i}@example.com" for i in range(1, num_rows + 1)],
        "age": np.random.randint(18, 80, size=num_rows),
        "country": np.random.choice(["US", "UK", "CA", "DE", "FR"], size=num_rows),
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
    # Example exploration: log basic info (in real use, might log to file or monitoring system)
    print(f"Raw data shape: {df.shape}")
    print(f"Missing values:\n{df.isnull().sum()}")


@task(retries=1, retry_delay_seconds=300)
def clean_data(raw_data_path: str):
    """Clean and standardize raw customer data."""
    df = pd.read_parquet(raw_data_path)
    # Basic cleaning: drop duplicates, handle missing emails, standardize country
    df = df.drop_duplicates(subset=["customer_id"])
    df["email"] = df["email"].fillna("missing@example.com")
    df["country"] = df["country"].str.upper()
    cleaned_path = "/tmp/airflow_dq_processing/cleaned_customers.parquet"
    df.to_parquet(cleaned_path, index=False)
    return cleaned_path


@task(retries=1, retry_delay_seconds=300)
def calculate_quality_score(cleaned_data_path: str):
    """Compute data quality scores (completeness, validity, consistency)."""
    df = pd.read_parquet(cleaned_data_path)
    total_cells = df.size
    missing_cells = df.isnull().sum().sum()
    completeness = 1.0 - (missing_cells / total_cells)

    # Validity: check email format (simplified)
    valid_emails = df["email"].str.contains(r".+@.+\..+", regex=True).sum()
    validity = valid_emails / len(df)

    # Consistency: check age range (18-100)
    consistent_age = ((df["age"] >= 18) & (df["age"] <= 100)).sum()
    consistency = consistent_age / len(df)

    dq_scores = {
        "completeness": completeness,
        "validity": validity,
        "consistency": consistency,
        "overall": (completeness + validity + consistency) / 3,
    }
    return dq_scores


@task(retries=1, retry_delay_seconds=300)
def feature_engineering(cleaned_data_path: str):
    """Derive additional customer features."""
    df = pd.read_parquet(cleaned_data_path)
    df["age_group"] = pd.cut(df["age"], bins=[0, 30, 50, 100], labels=["young", "middle", "senior"])
    df["tenure_days"] = (pd.Timestamp.now() - df["signup_date"]).dt.days
    final_path = "/tmp/airflow_dq_processing/final_customers.parquet"
    df.to_parquet(final_path, index=False)
    return final_path


@task(retries=1, retry_delay_seconds=300)
def save_and_report(dq_scores: dict, final_data_path: str):
    """Save final outputs and generate a data quality report."""
    # Save cleaned data as CSV
    df = pd.read_parquet(final_data_path)
    timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
    csv_path = f"/tmp/airflow_dq_processing/cleaned_customers_{timestamp}.csv"
    df.to_csv(csv_path, index=False)

    # Save quality report as JSON
    report_path = f"/tmp/airflow_dq_processing/dq_report_{timestamp}.json"
    with open(report_path, "w") as f:
        json.dump(dq_scores, f, indent=2)

    return csv_path, report_path


@flow(name="customer_dq_scoring_pipeline")
def customer_dq_scoring_pipeline():
    # Step 1: Generate synthetic data
    raw_path = generate_synthetic_data()

    # Step 2: Exploratory branch (runs in parallel with cleaning)
    explore_raw_data.submit(raw_path)

    # Step 3: Clean data
    cleaned_path = clean_data(raw_path)

    # Step 4: Fan-out to quality scoring and feature engineering (parallel)
    dq_scores_future = calculate_quality_score.submit(cleaned_path)
    final_path_future = feature_engineering.submit(cleaned_path)

    # Step 5: Fan-in to save and report
    save_and_report(
        dq_scores=dq_scores_future.result(),
        final_data_path=final_path_future.result()
    )


if __name__ == "__main__":
    # For local execution
    customer_dq_scoring_pipeline()

# Note: If scheduling is required, deploy this flow with a schedule using:
# prefect deployment build ... --schedule "interval 24h" (or appropriate cron)