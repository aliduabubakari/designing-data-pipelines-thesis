from datetime import datetime, timedelta
import os
import pandas as pd
import numpy as np
import json
from airflow import DAG
from airflow.operators.python import PythonOperator

# Constants
BASE_DIR = "/tmp/airflow_dq_processing"
RAW_DATA_PATH = os.path.join(BASE_DIR, "raw_customers.parquet")
CLEANED_DATA_PATH = os.path.join(BASE_DIR, "cleaned_customers.parquet")
FINAL_DATA_PATH = os.path.join(BASE_DIR, "final_customers.parquet")
REPORT_PATH = os.path.join(BASE_DIR, "dq_report_summary.json")
CSV_EXPORT_PATH = os.path.join(BASE_DIR, "cleaned_customers_export.csv")

DEFAULT_ARGS = {
    'owner': 'airflow',
    'depends_on_past': False,
    'start_date': datetime(2023, 1, 1),
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

def generate_synthetic_data(num_rows: int):
    os.makedirs(BASE_DIR, exist_ok=True)
    df = pd.DataFrame({
        'customer_id': range(1, num_rows + 1),
        'name': [f'Customer_{i}' for i in range(1, num_rows + 1)],
        'email': [f'user_{i}@example.com' for i in range(1, num_rows + 1)],
        'age': np.random.randint(18, 90, size=num_rows),
        'signup_date': pd.to_datetime('2023-01-01') + pd.to_timedelta(np.random.randint(0, 365, size=num_rows), unit='d')
    })
    df.to_parquet(RAW_DATA_PATH)
    print(f"Generated {num_rows} rows of synthetic data at {RAW_DATA_PATH}")

def explore_raw_data():
    df = pd.read_parquet(RAW_DATA_PATH)
    print(f"Exploration Summary:\nRows: {len(df)}\nColumns: {df.columns.tolist()}")
    print(df.describe())

def clean_data():
    df = pd.read_parquet(RAW_DATA_PATH)
    # Simulate cleaning: remove duplicates and handle missing values
    df = df.drop_duplicates().dropna()
    df.to_parquet(CLEANED_DATA_PATH)
    print(f"Cleaned data saved to {CLEANED_DATA_PATH}")

def calculate_quality_score():
    df = pd.read_parquet(CLEANED_DATA_PATH)
    # Simulate scoring logic
    completeness = 1.0 if not df.isnull().values.any() else 0.9
    validity = 1.0 if df['age'].between(0, 120).all() else 0.8
    consistency = 1.0
    
    dq_scores = {
        'completeness': completeness,
        'validity': validity,
        'consistency': consistency,
        'overall_score': (completeness + validity + consistency) / 3
    }
    print(f"Calculated DQ Scores: {dq_scores}")
    return dq_scores

def feature_engineering():
    df = pd.read_parquet(CLEANED_DATA_PATH)
    # Simulate feature engineering: age groups
    df['age_group'] = pd.cut(df['age'], bins=[0, 18, 35, 60, 120], labels=['Minor', 'Young Adult', 'Adult', 'Senior'])
    df.to_parquet(FINAL_DATA_PATH)
    print(f"Feature engineered data saved to {FINAL_DATA_PATH}")

def save_and_report(**kwargs):
    ti = kwargs['ti']
    # Pull scores from the calculate_quality_score task via XCom
    dq_scores = ti.xcom_pull(task_ids='calculate_quality_score')
    
    # Load final data
    df_final = pd.read_parquet(FINAL_DATA_PATH)
    df_cleaned = pd.read_parquet(CLEANED_DATA_PATH)
    
    # Save CSV export of cleaned data
    df_cleaned.to_csv(CSV_EXPORT_PATH, index=False)
    
    # Save JSON report
    with open(REPORT_PATH, 'w') as f:
        json.dump(dq_scores, f)
        
    print(f"Final outputs saved. Report: {REPORT_PATH}, CSV: {CSV_EXPORT_PATH}")

with DAG(
    dag_id='customer_dq_scoring_pipeline',
    default_args=DEFAULT_ARGS,
    description='Generate synthetic customer data, clean it, compute DQ scores, and engineer features',
    schedule_interval=None,
    catchup=False,
    tags=['data_quality'],
) as dag:

    t1_generate_data = PythonOperator(
        task_id='generate_synthetic_data',
        python_callable=generate_synthetic_data,
        op_kwargs={'num_rows': 3500},
    )

    t2_explore_data = PythonOperator(
        task_id='explore_raw_data',
        python_callable=explore_raw_data,
    )

    t3_clean_data = PythonOperator(
        task_id='clean_data',
        python_callable=clean_data,
    )

    t4_calculate_scores = PythonOperator(
        task_id='calculate_quality_score',
        python_callable=calculate_quality_score,
    )

    t5_feature_eng = PythonOperator(
        task_id='feature_engineering',
        python_callable=feature_engineering,
    )

    t6_save_report = PythonOperator(
        task_id='save_and_report',
        python_callable=save_and_report,
        provide_context=True,
    )

    # Define Dependencies
    # 1. Generation starts the flow
    # 2. Fan-out: Exploration (side branch) and Cleaning (main branch)
    t1_generate_data >> [t2_explore_data, t3_clean_data]

    # 3. Fan-out from cleaned data: Scoring and Feature Engineering
    t3_clean_data >> [t4_calculate_scores, t5_feature_eng]

    # 4. Fan-in: Both scoring and engineering must complete before saving/reporting
    [t4_calculate_scores, t5_feature_eng] >> t6_save_report