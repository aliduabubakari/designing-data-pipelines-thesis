from datetime import datetime, timedelta
from pathlib import Path

from airflow import DAG
from airflow.operators.python import PythonOperator


def generate_synthetic_data(num_rows: int = 3500, **context):
    import pandas as pd
    import numpy as np

    output_path = Path("/tmp/airflow_dq_processing/raw_customers.parquet")
    output_path.parent.mkdir(parents=True, exist_ok=True)

    np.random.seed(42)
    data = {
        "customer_id": range(1, num_rows + 1),
        "name": [f"Customer_{i}" for i in range(1, num_rows + 1)],
        "email": [f"customer_{i}@example.com" for i in range(1, num_rows + 1)],
        "age": np.random.randint(18, 80, size=num_rows),
        "signup_date": pd.date_range(start="2020-01-01", periods=num_rows, freq="D"),
    }
    df = pd.DataFrame(data)
    df.to_parquet(output_path, index=False)


def explore_raw_data(**context):
    import pandas as pd

    input_path = Path("/tmp/airflow_dq_processing/raw_customers.parquet")
    df = pd.read_parquet(input_path)
    # Perform exploratory analysis (e.g., logging stats)
    print(f"Raw data shape: {df.shape}")
    print(df.describe())


def clean_data(**context):
    import pandas as pd

    input_path = Path("/tmp/airflow_dq_processing/raw_customers.parquet")
    output_path = Path("/tmp/airflow_dq_processing/cleaned_customers.parquet")

    df = pd.read_parquet(input_path)
    # Basic cleaning: drop duplicates, handle missing (none in synthetic, but for illustration)
    df_clean = df.drop_duplicates().reset_index(drop=True)
    df_clean.to_parquet(output_path, index=False)


def calculate_quality_score(**context):
    import pandas as pd
    import json

    input_path = Path("/tmp/airflow_dq_processing/cleaned_customers.parquet")
    df = pd.read_parquet(input_path)

    total = len(df)
    completeness = df.notnull().mean().mean()
    validity = (df["age"].between(0, 120)).mean()  # simple validity rule
    consistency = 1.0  # placeholder

    dq_scores = {
        "completeness": float(completeness),
        "validity": float(validity),
        "consistency": float(consistency),
        "overall": float((completeness + validity + consistency) / 3),
    }

    # Push to XCom for downstream use
    context["task_instance"].xcom_push(key="dq_scores", value=dq_scores)


def feature_engineering(**context):
    import pandas as pd

    input_path = Path("/tmp/airflow_dq_processing/cleaned_customers.parquet")
    output_path = Path("/tmp/airflow_dq_processing/final_customers.parquet")

    df = pd.read_parquet(input_path)
    df["age_group"] = pd.cut(df["age"], bins=[0, 30, 50, 120], labels=["young", "middle", "senior"])
    df["days_since_signup"] = (pd.Timestamp.now() - df["signup_date"]).dt.days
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

    report = {
        "timestamp": timestamp,
        "record_count": len(df_final),
        "data_quality_scores": dq_scores,
    }
    with open(report_output, "w") as f:
        json.dump(report, f, indent=2)


default_args = {
    "owner": "data_quality_team",
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
    "start_date": datetime(2023, 1, 1),
}

with DAG(
    dag_id="customer_data_quality_scoring_dag",
    default_args=default_args,
    description="Customer Data Quality Scoring Pipeline",
    schedule_interval=None,
    catchup=False,
    tags=["data_quality"],
) as dag:

    generate_synthetic_data_task = PythonOperator(
        task_id="generate_synthetic_data",
        python_callable=generate_synthetic_data,
        op_kwargs={"num_rows": 3500},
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

    # Define dependencies
    generate_synthetic_data_task >> [explore_raw_data_task, clean_data_task]
    clean_data_task >> [calculate_quality_score_task, feature_engineering_task]
    [calculate_quality_score_task, feature_engineering_task] >> save_and_report_task