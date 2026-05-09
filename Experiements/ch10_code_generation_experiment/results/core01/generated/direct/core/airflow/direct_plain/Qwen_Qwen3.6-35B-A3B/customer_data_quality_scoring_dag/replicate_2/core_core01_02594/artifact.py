import os
import json
import pandas as pd
from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator

OUTPUT_DIR = "/tmp/airflow_dq_processing"

def generate_synthetic_data(**kwargs):
    os.makedirs(OUTPUT_DIR, exist_ok=True)
    num_rows = kwargs.get("num_rows", 3500)
    df = pd.DataFrame({
        "customer_id": range(1, num_rows + 1),
        "name": [f"Customer_{i}" for i in range(1, num_rows + 1)],
        "email": [f"customer_{i}@example.com" for i in range(1, num_rows + 1)],
        "age": [20 + (i % 50) for i in range(1, num_rows + 1)],
        "signup_date": pd.date_range("2020-01-01", periods=num_rows, freq="D")
    })
    df.loc[::100, "email"] = None
    df.loc[::50, "age"] = -1
    df.to_parquet(os.path.join(OUTPUT_DIR, "raw_customers.parquet"), index=False)
    print(f"Generated {num_rows} synthetic customer records.")

def explore_raw_data(**kwargs):
    df = pd.read_parquet(os.path.join(OUTPUT_DIR, "raw_customers.parquet"))
    print(f"Explored raw data: shape={df.shape}, nulls:\n{df.isnull().sum()}")

def clean_data(**kwargs):
    df = pd.read_parquet(os.path.join(OUTPUT_DIR, "raw_customers.parquet"))
    df = df.dropna(subset=["email"])
    df = df[df["age"] > 0]
    df["email"] = df["email"].str.lower().str.strip()
    df.to_parquet(os.path.join(OUTPUT_DIR, "cleaned_customers.parquet"), index=False)
    print("Data cleaned and saved.")

def calculate_quality_score(**kwargs):
    df = pd.read_parquet(os.path.join(OUTPUT_DIR, "cleaned_customers.parquet"))
    total = len(df)
    completeness = 1.0 - (df.isnull().sum().sum() / (total * len(df.columns)))
    validity = (df["age"] > 0).mean()
    consistency = df["email"].str.contains(r"^[a-z0-9._%+-]+@[a-z0-9.-]+\.[a-z]{2,}$", regex=True).mean()
    dq_scores = {
        "completeness": round(completeness, 4),
        "validity": round(validity, 4),
        "consistency": round(consistency, 4),
        "total_records": total
    }
    print(f"DQ Scores: {dq_scores}")
    return dq_scores

def feature_engineering(**kwargs):
    df = pd.read_parquet(os.path.join(OUTPUT_DIR, "cleaned_customers.parquet"))
    df["age_group"] = pd.cut(df["age"], bins=[0, 18, 35, 55, 100], labels=["Young", "Adult", "Middle", "Senior"], include_lowest=True)
    df["signup_month"] = df["signup_date"].dt.to_period("M")
    df.to_parquet(os.path.join(OUTPUT_DIR, "final_customers.parquet"), index=False)
    print("Feature engineering complete.")

def save_and_report(**kwargs):
    ti = kwargs.get("ti")
    dq_scores = ti.xcom_pull(task_ids="calculate_quality_score")
    df = pd.read_parquet(os.path.join(OUTPUT_DIR, "final_customers.parquet"))
    csv_path = os.path.join(OUTPUT_DIR, "cleaned_customers_export.csv")
    df.to_csv(csv_path, index=False)
    report_path = os.path.join(OUTPUT_DIR, f"dq_report_{pd.Timestamp.now().strftime('%Y%m%d_%H%M%S')}.json")
    with open(report_path, "w") as f:
        json.dump(dq_scores, f, indent=2)
    print(f"Saved CSV to {csv_path} and report to {report_path}")

default_args = {
    "owner": "data_engineering",
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
    "start_date": datetime(2023, 1, 1),
}

with DAG(
    dag_id="customer_data_quality_scoring_dag",
    default_args=default_args,
    schedule_interval=None,
    catchup=False,
    tags=["data_quality", "batch"],
) as dag:

    t_generate = PythonOperator(
        task_id="generate_synthetic_data",
        python_callable=generate_synthetic_data,
        op_kwargs={"num_rows": 3500},
    )

    t_explore = PythonOperator(
        task_id="explore_raw_data",
        python_callable=explore_raw_data,
    )

    t_clean = PythonOperator(
        task_id="clean_data",
        python_callable=clean_data,
    )

    t_score = PythonOperator(
        task_id="calculate_quality_score",
        python_callable=calculate_quality_score,
    )

    t_feature = PythonOperator(
        task_id="feature_engineering",
        python_callable=feature_engineering,
    )

    t_save = PythonOperator(
        task_id="save_and_report",
        python_callable=save_and_report,
    )

    t_generate >> [t_explore, t_clean]
    t_clean >> [t_score, t_feature]
    [t_score, t_feature] >> t_save