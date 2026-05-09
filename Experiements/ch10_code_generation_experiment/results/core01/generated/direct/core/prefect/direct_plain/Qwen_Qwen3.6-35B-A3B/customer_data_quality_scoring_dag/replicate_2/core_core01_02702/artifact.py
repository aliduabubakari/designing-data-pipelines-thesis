import os
import json
import random
import pandas as pd
from prefect import flow, task
from prefect.utilities.async_utils import gather

# Deployment Scheduling Note: Schedule type/expression is unknown. 
# For production, configure a deployment with a cron or interval schedule using `prefect deployment create` or the UI.

BASE_DIR = "/tmp/airflow_dq_processing"

@task(retries=1, retry_delay_seconds=300)
def generate_synthetic_data(num_rows=3500):
    os.makedirs(BASE_DIR, exist_ok=True)
    data = {
        "customer_id": range(1, num_rows + 1),
        "name": [f"Customer_{i}" for i in range(1, num_rows + 1)],
        "email": [f"customer_{i}@example.com" for i in range(1, num_rows + 1)],
        "age": [random.randint(18, 80) for _ in range(num_rows)],
        "signup_date": pd.date_range("2020-01-01", periods=num_rows, freq="D")
    }
    df = pd.DataFrame(data)
    df.loc[df.sample(frac=0.1).index, "email"] = None
    df.loc[df.sample(frac=0.05).index, "age"] = None
    path = os.path.join(BASE_DIR, "raw_customers.parquet")
    df.to_parquet(path)
    return path

@task(retries=1, retry_delay_seconds=300)
def explore_raw_data(raw_path):
    df = pd.read_parquet(raw_path)
    print(f"Exploratory analysis on {len(df)} rows. Missing values:\n{df.isnull().sum()}")
    return None

@task(retries=1, retry_delay_seconds=300)
def clean_data(raw_path):
    df = pd.read_parquet(raw_path)
    df = df.dropna(subset=["email"])
    df["age"] = df["age"].fillna(df["age"].median())
    df["name"] = df["name"].str.strip()
    path = os.path.join(BASE_DIR, "cleaned_customers.parquet")
    df.to_parquet(path)
    return path

@task(retries=1, retry_delay_seconds=300)
def calculate_quality_score(cleaned_path):
    df = pd.read_parquet(cleaned_path)
    total_cells = df.shape[0] * df.shape[1]
    missing_cells = df.isnull().sum().sum()
    completeness = 1.0 - (missing_cells / total_cells)
    validity = 1.0
    consistency = 1.0
    scores = {"completeness": completeness, "validity": validity, "consistency": consistency}
    return scores

@task(retries=1, retry_delay_seconds=300)
def feature_engineering(cleaned_path):
    df = pd.read_parquet(cleaned_path)
    df["age_group"] = pd.cut(df["age"], bins=[0, 18, 35, 55, 100], labels=["Young", "Adult", "Middle", "Senior"])
    df["email_length"] = df["email"].str.len()
    path = os.path.join(BASE_DIR, "final_customers.parquet")
    df.to_parquet(path)
    return path

@task(retries=1, retry_delay_seconds=300)
def save_and_report(dq_scores, final_path):
    os.makedirs(BASE_DIR, exist_ok=True)
    df = pd.read_parquet(final_path)
    csv_path = os.path.join(BASE_DIR, "cleaned_customers_export.csv")
    df.to_csv(csv_path, index=False)
    report_path = os.path.join(BASE_DIR, "dq_report.json")
    with open(report_path, "w") as f:
        json.dump(dq_scores, f, indent=2)
    return {"csv_export": csv_path, "quality_report": report_path}

@flow(name="customer_dq_scoring_pipeline")
def run_pipeline():
    raw_path = generate_synthetic_data(num_rows=3500)
    explore_raw_data(raw_path)
    cleaned_path = clean_data(raw_path)

    score_future = calculate_quality_score.submit(cleaned_path)
    feature_future = feature_engineering.submit(cleaned_path)

    dq_scores, final_path = gather(score_future, feature_future)

    save_and_report(dq_scores, final_path)

if __name__ == "__main__":
    run_pipeline()