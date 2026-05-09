import os
import json
import pandas as pd
import numpy as np
from prefect import flow, task

PROCESSING_DIR = "/tmp/airflow_dq_processing"

@task(retries=1, retry_delay_seconds=300)
def generate_synthetic_data(num_rows: int = 3500) -> str:
    os.makedirs(PROCESSING_DIR, exist_ok=True)
    np.random.seed(42)
    data = {
        "customer_id": range(1, num_rows + 1),
        "name": [f"Customer_{i}" for i in range(1, num_rows + 1)],
        "email": [f"customer{i}@example.com" for i in range(1, num_rows + 1)],
        "age": np.random.randint(18, 80, num_rows),
        "signup_date": pd.date_range("2020-01-01", periods=num_rows, freq="D"),
        "is_active": np.random.choice([True, False], num_rows),
        "missing_field": np.random.choice([None, "value"], num_rows)
    }
    df = pd.DataFrame(data)
    df.loc[np.random.choice(df.index, num_rows // 10), "email"] = None
    df.loc[np.random.choice(df.index, num_rows // 10), "age"] = None
    out_path = os.path.join(PROCESSING_DIR, "raw_customers.parquet")
    df.to_parquet(out_path, index=False)
    return out_path

@task(retries=1, retry_delay_seconds=300)
def explore_raw_data(raw_path: str) -> None:
    df = pd.read_parquet(raw_path)
    print(f"Explored {len(df)} rows. Shape: {df.shape}")
    print(df.head())

@task(retries=1, retry_delay_seconds=300)
def clean_data(raw_path: str) -> str:
    df = pd.read_parquet(raw_path)
    df = df.drop_duplicates(subset=["customer_id"])
    df["email"] = df["email"].fillna("unknown@example.com")
    df["age"] = df["age"].fillna(df["age"].median())
    df["signup_date"] = pd.to_datetime(df["signup_date"])
    out_path = os.path.join(PROCESSING_DIR, "cleaned_customers.parquet")
    df.to_parquet(out_path, index=False)
    return out_path

@task(retries=1, retry_delay_seconds=300)
def calculate_quality_score(cleaned_path: str) -> dict:
    df = pd.read_parquet(cleaned_path)
    total = len(df)
    completeness = 1 - (df.isnull().sum().sum() / (total * len(df.columns)))
    validity = 1 - (df["email"].isnull().sum() / total)
    consistency = 1 - (df["age"].isnull().sum() / total)
    scores = {
        "completeness": round(completeness, 4),
        "validity": round(validity, 4),
        "consistency": round(consistency, 4),
        "total_records": total
    }
    print(f"DQ Scores: {scores}")
    return scores

@task(retries=1, retry_delay_seconds=300)
def feature_engineering(cleaned_path: str) -> str:
    df = pd.read_parquet(cleaned_path)
    df["age_group"] = pd.cut(df["age"], bins=[0, 25, 40, 60, 100], labels=["Young", "Mid", "Senior", "Elder"])
    df["years_since_signup"] = (pd.Timestamp.now() - df["signup_date"]).dt.days
    out_path = os.path.join(PROCESSING_DIR, "final_customers.parquet")
    df.to_parquet(out_path, index=False)
    return out_path

@task(retries=1, retry_delay_seconds=300)
def save_and_report(final_path: str, dq_scores: dict) -> None:
    df = pd.read_parquet(final_path)
    csv_path = os.path.join(PROCESSING_DIR, "cleaned_customers_export.csv")
    df.to_csv(csv_path, index=False)
    report_path = os.path.join(PROCESSING_DIR, "dq_report.json")
    with open(report_path, "w") as f:
        json.dump(dq_scores, f, indent=2)
    print(f"Saved CSV to {csv_path} and report to {report_path}")

@flow(name="customer_dq_scoring_pipeline")
def customer_dq_scoring_flow():
    # Schedule type is unknown; configure deployment scheduling via `prefect deployment create` or UI when ready.
    raw_path = generate_synthetic_data(num_rows=3500)

    # Exploratory side branch
    explore_raw_data(raw_path)

    # Main processing branch
    cleaned_path = clean_data(raw_path)

    # Fan-out / Fan-in pair: calculate_quality_score and feature_engineering run in parallel
    dq_scores = calculate_quality_score(cleaned_path)
    final_path = feature_engineering(cleaned_path)

    # Fan-in convergence
    save_and_report(final_path, dq_scores)

if __name__ == "__main__":
    customer_dq_scoring_flow()