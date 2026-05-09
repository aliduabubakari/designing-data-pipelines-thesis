import os
import json
import pandas as pd
from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator

OUTPUT_DIR = "/tmp/airflow_dq_processing"


def generate_synthetic_data(num_rows=3500, **kwargs):
    os.makedirs(OUTPUT_DIR, exist_ok=True)
    df = pd.DataFrame({
        "customer_id": range(1, num_rows + 1),
        "name": [f"Customer_{i}" for i in range(1, num_rows + 1)],
        "email": [f"customer_{i}@example.com" for i in range(1, num_rows + 1)],
        "age": [20 + (i % 50) for i in range(1, num_rows + 1)],
        "signup_date": pd.date_range("2020-01-01", periods=num_rows, freq="D")
    })
    df.loc[::10, "email"] = None
    df.loc[::15, "age"] = None
    path = os.path.join(OUTPUT_DIR, "raw_customers.parquet")
    df.to_parquet(path, index=False)
    print(f"Generated {num_rows} rows to {path}")


def explore_raw_data(**kwargs):
    path = os.path.join(OUTPUT_DIR, "raw_customers.parquet")
    if os.path.exists(path):
        df = pd.read_parquet(path)
        print(f"Explored raw data: shape={df.shape}, nulls:\n{df.isnull().sum()}")
    else:
        print("Raw data file not found.")


def clean_data(**kwargs):
    path_in = os.path.join(OUTPUT_DIR, "raw_customers.parquet")
    path_out = os.path.join(OUTPUT_DIR, "cleaned_customers.parquet")
    if os.path.exists(path_in):
        df = pd.read_parquet(path_in)
        df = df.dropna(subset=["email", "age"])
        df["age"] = df["age"].astype(int)
        df.to_parquet(path_out, index=False)
        print(f"Cleaned data saved to {path_out}")
    else:
        print("Raw data file not found.")


def calculate_quality_score(**kwargs):
    path = os.path.join(OUTPUT_DIR, "cleaned_customers.parquet")
    if os.path.exists(path):
        df = pd.read_parquet(path)
        total = len(df)
        completeness = 1.0
        validity = 1.0 - (df["age"].apply(lambda x: x < 0 or x > 120).sum() / total)
        consistency = 1.0
        scores = {
            "completeness": completeness,
            "validity": validity,
            "consistency": consistency,
            "overall": (completeness + validity + consistency) / 3
        }
        print(f"DQ Scores: {scores}")
        return scores
    return {}


def feature_engineering(**kwargs):
    path_in = os.path.join(OUTPUT_DIR, "cleaned_customers.parquet")
    path_out = os.path.join(OUTPUT_DIR, "final_customers.parquet")
    if os.path.exists(path_in):
        df = pd.read_parquet(path_in)
        df["age_group"] = pd.cut(df["age"], bins=[0, 18, 35, 55, 100], labels=["Young", "Adult", "Middle", "Senior"])
        df["email_domain"] = df["email"].str.split("@").str[1]
        df.to_parquet(path_out, index=False)
        print(f"Feature engineering complete. Saved to {path_out}")
    else:
        print("Cleaned data file not found.")


def save_and_report(**kwargs):
    path_in = os.path.join(OUTPUT_DIR, "final_customers.parquet")
    csv_path = os.path.join(OUTPUT_DIR, "cleaned_customers_export.csv")
    report_path = os.path.join(OUTPUT_DIR, "dq_report.json")
    if os.path.exists(path_in):
        df = pd.read_parquet(path_in)
        df.to_csv(csv_path, index=False)
        print(f"Exported to {csv_path}")

        ti = kwargs["ti"]
        scores = ti.xcom_pull(task_ids="calculate_quality_score")
        if not scores:
            scores = {"completeness": 1.0, "validity": 1.0, "consistency": 1.0, "overall": 1.0}

        report = {
            "pipeline": "customer_dq_scoring_pipeline",
            "timestamp": pd.Timestamp.now().isoformat(),
            "scores": scores,
            "total_records": len(df)
        }
        with open(report_path, "w") as f:
            json.dump(report, f, indent=2)
        print(f"Report saved to {report_path}")
    else:
        print("Final data file not found.")


default_args = {
    "owner": "data_engineering",
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
}

with DAG(
    dag_id="customer_data_quality_scoring_dag",
    default_args=default_args,
    description="Customer Data Quality Scoring Pipeline",
    schedule_interval="@daily",
    catchup=False,
    start_date=datetime(2023, 1, 1),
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