from datetime import datetime, timedelta
from pathlib import Path

from airflow import DAG
from airflow.operators.python import PythonOperator


def generate_synthetic_data(**context):
    import pandas as pd
    output_path = Path("/tmp/airflow_dq_processing/raw_customers.parquet")
    output_path.parent.mkdir(parents=True, exist_ok=True)
    df = pd.DataFrame({
        "customer_id": range(1, 3501),
        "name": [f"Customer_{i}" for i in range(1, 3501)],
        "email": [f"customer_{i}@example.com" for i in range(1, 3501)],
        "age": [20 + (i % 50) for i in range(1, 3501)]
    })
    df.to_parquet(output_path, index=False)


def explore_raw_data(**context):
    import pandas as pd
    input_path = Path("/tmp/airflow_dq_processing/raw_customers.parquet")
    df = pd.read_parquet(input_path)
    # Perform exploratory analysis (e.g., print shape, dtypes, etc.)
    print(f"Raw data shape: {df.shape}")
    print(df.dtypes)


def clean_data(**context):
    import pandas as pd
    input_path = Path("/tmp/airflow_dq_processing/raw_customers.parquet")
    output_path = Path("/tmp/airflow_dq_processing/cleaned_customers.parquet")
    df = pd.read_parquet(input_path)
    # Basic cleaning: drop duplicates, handle missing values, standardize
    df_clean = df.drop_duplicates().fillna("")
    df_clean.to_parquet(output_path, index=False)


def calculate_quality_score(**context):
    import pandas as pd
    import json
    from datetime import datetime
    input_path = Path("/tmp/airflow_dq_processing/cleaned_customers.parquet")
    df = pd.read_parquet(input_path)
    total = len(df)
    completeness = df.notnull().mean().mean()
    validity = (df["email"].str.contains("@")).mean() if "email" in df else 1.0
    consistency = 1.0  # Placeholder
    dq_scores = {
        "completeness": float(completeness),
        "validity": float(validity),
        "consistency": float(consistency),
        "timestamp": datetime.utcnow().isoformat()
    }
    context["ti"].xcom_push(key="dq_scores", value=dq_scores)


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
    import glob
    dq_scores = context["ti"].xcom_pull(task_ids="calculate_quality_score", key="dq_scores")
    final_data_path = Path("/tmp/airflow_dq_processing/final_customers.parquet")
    df_final = pd.read_parquet(final_data_path)
    # Save CSV
    csv_path = Path("/tmp/airflow_dq_processing/cleaned_customers_{}.csv".format(
        datetime.utcnow().strftime("%Y%m%d_%H%M%S")
    ))
    df_final.to_csv(csv_path, index=False)
    # Save report
    report_path = Path("/tmp/airflow_dq_processing/dq_report_{}.json".format(
        datetime.utcnow().strftime("%Y%m%d_%H%M%S")
    ))
    with open(report_path, "w") as f:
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
    description="Customer Data Quality Scoring Pipeline",
    schedule_interval=None,
    catchup=False,
    tags=["data_quality"],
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