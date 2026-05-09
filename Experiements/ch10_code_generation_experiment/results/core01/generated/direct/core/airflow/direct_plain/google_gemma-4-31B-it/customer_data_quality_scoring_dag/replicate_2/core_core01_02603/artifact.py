import os
import pandas as pd
import numpy as np
import json
from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator

# Constants for file paths
BASE_DIR = "/tmp/airflow_dq_processing"
RAW_DATA_PATH = os.path.join(BASE_DIR, "raw_customers.parquet")
CLEANED_DATA_PATH = os.path.join(BASE_DIR, "cleaned_customers.parquet")
FINAL_DATA_PATH = os.path.join(BASE_DIR, "final_customers.parquet")

def ensure_dir():
    if not os.path.exists(BASE_DIR):
        os.makedirs(BASE_DIR)

def generate_synthetic_data(**kwargs):
    ensure_dir()
    num_rows = 3500
    data = {
        'customer_id': range(num_rows),
        'name': [f"Customer_{i}" for i in range(num_rows)],
        'email': [f"user_{i}@example.com" if i % 10 != 0 else None for i in range(num_rows)],
        'age': np.random.randint(18, 90, size=num_rows),
        'signup_date': pd.date_range(start='2020-01-01', periods=num_rows, freq='H')
    }
    df = pd.DataFrame(data)
    df.to_parquet(RAW_DATA_PATH)
    print(f"Generated {num_rows} rows at {RAW_DATA_PATH}")

def explore_raw_data(**kwargs):
    df = pd.read_parquet(RAW_DATA_PATH)
    print("--- Exploratory Data Analysis ---")
    print(df.describe())
    print(df.info())
    print("Null counts:\n", df.isnull().sum())

def clean_data(**kwargs):
    df = pd.read_parquet(RAW_DATA_PATH)
    # Simple cleaning: fill missing emails and ensure types
    df['email'] = df['email'].fillna('unknown@example.com')
    df.to_parquet(CLEANED_DATA_PATH)
    print(f"Cleaned data saved to {CLEANED_DATA_PATH}")

def calculate_quality_score(**kwargs):
    df = pd.read_parquet(CLEANED_DATA_PATH)
    # Compute simple DQ scores
    completeness = df.notnull().mean().mean()
    validity = (df['age'] >= 0).mean()
    consistency = 1.0 # Placeholder for consistency check
    
    dq_scores = {
        "completeness": float(completeness),
        "validity": float(validity),
        "consistency": float(consistency),
        "overall_score": float((completeness + validity + consistency) / 3)
    }
    # Push to XCom for the final reporting step
    return dq_scores

def feature_engineering(**kwargs):
    df = pd.read_parquet(CLEANED_DATA_PATH)
    # Derive a simple feature: age group
    df['age_group'] = pd.cut(df['age'], bins=[0, 30, 60, 120], labels=['Young', 'Adult', 'Senior'])
    df.to_parquet(FINAL_DATA_PATH)
    print(f"Feature engineered data saved to {FINAL_DATA_PATH}")

def save_and_report(**kwargs):
    ti = kwargs['ti']
    dq_scores = ti.xcom_pull(task_ids='calculate_quality_score')
    df = pd.read_parquet(FINAL_DATA_PATH)
    
    # Save CSV export
    csv_path = os.path.join(BASE_DIR, f"cleaned_customers_{datetime.now().strftime('%Y%m%d')}.csv")
    df.to_csv(csv_path, index=False)
    
    # Save JSON report
    report_path = os.path.join(BASE_DIR, f"dq_report_{datetime.now().strftime('%Y%m%d')}.json")
    with open(report_path, 'w') as f:
        json.dump(dq_scores, f)
    
    print(f"Final artifacts saved: {csv_path}, {report_path}")

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'start_date': datetime(2023, 1, 1),
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

with DAG(
    dag_id='customer_data_quality_scoring_dag',
    default_args=default_args,
    description='customer_dq_scoring_pipeline',
    schedule_interval=None,
    catchup=False,
    tags=['data_quality'],
) as dag:

    t1 = PythonOperator(
        task_id='generate_synthetic_data',
        python_callable=generate_synthetic_data,
    )

    t2 = PythonOperator(
        task_id='explore_raw_data',
        python_callable=explore_raw_data,
    )

    t3 = PythonOperator(
        task_id='clean_data',
        python_callable=clean_data,
    )

    t4 = PythonOperator(
        task_id='calculate_quality_score',
        python_callable=calculate_quality_score,
    )

    t5 = PythonOperator(
        task_id='feature_engineering',
        python_callable=feature_engineering,
    )

    t6 = PythonOperator(
        task_id='save_and_report',
        python_callable=save_and_report,
    )

    # Topology:
    # generate_synthetic_data -> explore_raw_data
    # generate_synthetic_data -> clean_data
    # clean_data -> calculate_quality_score
    # clean_data -> feature_engineering
    # calculate_quality_score -> save_and_report
    # feature_engineering -> save_and_report

    t1 >> [t2, t3]
    t3 >> [t4, t5]
    [t4, t5] >> t6