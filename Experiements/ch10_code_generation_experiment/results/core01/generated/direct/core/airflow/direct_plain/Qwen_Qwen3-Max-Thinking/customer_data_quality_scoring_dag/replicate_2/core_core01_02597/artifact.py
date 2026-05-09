from datetime import datetime, timedelta
from pathlib import Path

from airflow import DAG
from airflow.operators.python import PythonOperator


def generate_synthetic_data(**context):
    import pandas as pd
    import numpy as np

    num_rows = 3500
    output_path = Path("/tmp/airflow_dq_processing/raw_customers.parquet")
    output_path.parent.mkdir(parents=True, exist_ok=True)

    df = pd.DataFrame({
        "customer_id": range(1, num_rows + 1),
        "name": [f"Customer_{i}" for i in range(1, num_rows + 1)],
        "email": [f"customer{i}@example.com" for i in range(1, num_rows + 1)],
        "age": np.random.randint(18, 80, size=num_rows),
        "signup_date": pd.date_range(start="2020-01-01", periods=num_rows, freq="D"),
    })
    df.to_parquet(output_path, index=False)


def explore_raw_data(**context):
    import pandas as pd

    input_path = Path("/tmp/airflow_dq_processing/raw_customers.parquet")
    df = pd.read_parquet(input_path)
    # Perform exploratory analysis (e.g., print summary stats)
    print(df.describe())


def clean_data(**context):
    import pandas as pd

    input_path = Path("/tmp/airflow_dq_processing/raw_customers.parquet")
    output_path = Path("/tmp/airflow_dq_processing/cleaned_customers.parquet")

    df = pd.read_parquet(input_path)
    # Basic cleaning: drop duplicates, handle missing values, standardize formats
    df_clean = df.drop_duplicates().reset_index(drop=True)
    df_clean["email"] = df_clean["email"].str.lower()
    df_clean.to_parquet(output_path, index=False)


def calculate_quality_score(**context):
    import pandas as pd
    import json

    input_path = Path("/tmp/airflow_dq_processing/cleaned_customers.parquet")
    df = pd.read_parquet(input_path)

    # Compute basic DQ scores
    completeness = df.notnull().mean().mean()
    validity = (df["email"].str.contains("@", na=False)).mean()
    consistency = 1.0  # Placeholder

    dq_scores = {
        "completeness": float(completeness),
        "validity": float(validity),
        "consistency": float(consistency),
        "overall": float((completeness + validity + consistency) / 3)
    }

    # Push to XCom for downstream use
    context["task_instance"].xcom_push(key="dq_scores", value=dq_scores)


def feature_engineering(**context):
    import pandas as pd

    input_path = Path("/tmp/airflow_dq_processing/cleaned_customers.parquet")
    output_path = Path("/tmp/airflow_dq_processing/final_customers.parquet")

    df = pd.read_parquet(input_path)
    # Example feature: age group
    df["age_group"] = pd.cut(df["age"], bins=[0, 30, 50, 100], labels=["young", "middle", "senior"])
    df.to_parquet(output_path, index=False)


def save_and_report(**context):
    import pandas as pd
    import json
    from datetime import datetime

    dq_scores = context["task_instance"].xcom_pull(task_ids="calculate_quality_score", key="dq_scores")
    final_data_path = Path("/tmp/airflow_dq_processing/final_customers.parquet")
    df_final = pd.read_parquet(final_data_path)

    timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
    csv_output = Path(f"/tmp/airflow_dq_processing/cleaned_customers_{timestamp}.csv")
    report_output = Path(f"/tmp/airflow_dq_processing/dq_report_{timestamp}.json")

    df_final.to_csv(csv_output, index=False)
    with open(report_output, "w") as f:
        json.dump(dq_scores, f, indent=2)


default_args = {
    "owner": "data_quality_team",
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
    "start_date": datetime(2023, 1, 1),
}

with DAG(
    dag_id="customer_data_quality_scoring_dag",
    default_args=default_args,
    schedule_interval=None,
    catchup=False,
    description="Customer Data Quality Scoring Pipeline",
    tags=["data_quality", "customer_data"],
) as dag:

    generate_synthetic_data_task = PythonOperator(
        task_id="generate_synthetic_data",
        python_callable=generate_synthetic_data,
    )

    explore_raw_data_task = PythonOperator(
        task_id="explore_raw_data",
        python_callable=explore_raw_data,
    )

    clean_data_task = PythonOperator(
        task_id="clean_data",
        python_callable=clean_data,
    )

    calculate_quality_score_task = PythonOperator(
        task_id="calculate_quality_score",
        python_callable=calculate_quality_score,
    )

    feature_engineering_task = PythonOperator(
        task_id="feature_engineering",
        python_callable=feature_engineering,
    )

    save_and_report_task = PythonOperator(
        task_id="save_and_report",
        python_callable=save_and_report,
    )

    # Set dependencies
    generate_synthetic_data_task >> [explore_raw_data_task, clean_data_task]
    clean_data_task >> [calculate_quality_score_task, feature_engineering_task]
    [calculate_quality_score_task, feature_engineering_task] >> save_and_report_task