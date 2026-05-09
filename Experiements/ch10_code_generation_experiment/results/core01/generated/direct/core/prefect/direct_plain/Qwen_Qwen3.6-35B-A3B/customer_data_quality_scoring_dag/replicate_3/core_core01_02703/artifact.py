import os
import json
import pandas as pd
from prefect import flow, task

PROCESSING_DIR = "/tmp/airflow_dq_processing"

@task(retries=1, retry_delay_seconds=300)
def generate_synthetic_data(num_rows=3500):
    os.makedirs(PROCESSING_DIR, exist_ok=True)
    data = {
        "customer_id": range(1, num_rows + 1),
        "name": [f"Customer_{i}" for i in range(1, num_rows + 1)],
        "email": [f"customer_{i}@example.com" for i in range(1, num_rows + 1)],
        "age": [20 + (i % 50) for i in range(1, num_rows + 1)],
        "signup_date": pd.date_range("2020-01-01", periods=num_rows, freq="D")
    }
    df = pd.DataFrame(data)
    df.loc[::10, "email"] = None
    df.loc[::15, "age"] = None
    path = os.path.join(PROCESSING_DIR, "raw_customers.parquet")
    df.to_parquet(path)
    return path

@task(retries=1, retry_delay_seconds=300)
def explore_raw_data(raw_path):
    df = pd.read_parquet(raw_path)
    print(f"Explored {len(df)} raw records.")
    return None

@task(retries=1, retry_delay_seconds=300)
def clean_data(raw_path):
    df = pd.read_parquet(raw_path)
    df = df.dropna(subset=["email"])
    df["age"] = df["age"].fillna(df["age"].median())
    df["name"] = df["name"].str.strip()
    path = os.path.join(PROCESSING_DIR, "cleaned_customers.parquet")
    df.to_parquet(path)
    return path

@task(retries=1, retry_delay_seconds=300)
def calculate_quality_score(cleaned_path):
    df = pd.read_parquet(cleaned_path)
    total = len(df)
    completeness = 1.0
    validity = df["age"].notna().mean()
    consistency = df["email"].notna().mean()
    scores = {
        "completeness": completeness,
        "validity": validity,
        "consistency": consistency,
        "total_records": total
    }
    return scores

@task(retries=1, retry_delay_seconds=300)
def feature_engineering(cleaned_path):
    df = pd.read_parquet(cleaned_path)
    df["age_group"] = pd.cut(df["age"], bins=[0, 18, 35, 55, 100], labels=["Young", "Adult", "Middle", "Senior"])
    df["email_length"] = df["email"].str.len()
    path = os.path.join(PROCESSING_DIR, "final_customers.parquet")
    df.to_parquet(path)
    return path

@task(retries=1, retry_delay_seconds=300)
def save_and_report(dq_scores, final_path):
    os.makedirs(PROCESSING_DIR, exist_ok=True)
    df = pd.read_parquet(final_path)
    csv_path = os.path.join(PROCESSING_DIR, "cleaned_customers_export.csv")
    df.to_csv(csv_path, index=False)

    report_path = os.path.join(PROCESSING_DIR, "dq_report.json")
    with open(report_path, "w") as f:
        json.dump(dq_scores, f, indent=2)
    print(f"Report saved to {report_path}")

@flow(name="customer_dq_scoring_pipeline")
def customer_dq_scoring_pipeline():
    # Schedule type is unknown. For production deployment scheduling,
    # configure a cron or interval schedule via Prefect CLI/UI:
    # prefect deployment build -s "0 0 * * *" -n customer_dq_scoring_pipeline
    print("Starting Customer Data Quality Scoring Pipeline")

    raw_path = generate_synthetic_data()

    # Exploratory side branch (no downstream dependencies)
    explore_raw_data(raw_path)

    # Fan-out: clean_data -> calculate_quality_score & feature_engineering
    clean_future = clean_data.submit(raw_path)
    score_future = calculate_quality_score.submit(clean_future)
    feature_future = feature_engineering.submit(clean_future)

    # Gather results for fan-in
    dq_scores = score_future.result()
    final_path = feature_future.result()

    # Fan-in
    save_and_report(dq_scores, final_path)
    print("Pipeline completed successfully.")

if __name__ == "__main__":
    customer_dq_scoring_pipeline()