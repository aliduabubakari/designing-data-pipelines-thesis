import json
import os
import pandas as pd
import numpy as np
from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.empty import EmptyOperator
from airflow.utils.dates import days_ago

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

def generate_synthetic_data(**kwargs):
    num_rows = 3500
    np.random.seed(42)
    data = {
        'customer_id': range(1, num_rows + 1),
        'name': [f'Customer_{i}' for i in range(1, num_rows + 1)],
        'email': [f'customer_{i}@example.com' for i in range(1, num_rows + 1)],
        'age': np.random.randint(18, 80, num_rows),
        'income': np.random.normal(50000, 15000, num_rows).astype(int),
        'signup_date': pd.date_range(start='2020-01-01', periods=num_rows, freq='D').tolist(),
        'region': np.random.choice(['North', 'South', 'East', 'West'], num_rows),
    }
    df = pd.DataFrame(data)
    os.makedirs('/tmp/airflow_dq_processing', exist_ok=True)
    df.to_parquet('/tmp/airflow_dq_processing/raw_customers.parquet')

def explore_raw_data(**kwargs):
    df = pd.read_parquet('/tmp/airflow_dq_processing/raw_customers.parquet')
    print(f"Raw data shape: {df.shape}")
    print("Raw data info:")
    print(df.info())
    print("Raw data describe:")
    print(df.describe())

def clean_data(**kwargs):
    df = pd.read_parquet('/tmp/airflow_dq_processing/raw_customers.parquet')
    df_clean = df.copy()
    df_clean['email'] = df_clean['email'].str.lower()
    df_clean['region'] = df_clean['region'].str.strip().str.title()
    df_clean = df_clean.dropna()
    df_clean.to_parquet('/tmp/airflow_dq_processing/cleaned_customers.parquet')

def calculate_quality_score(**kwargs):
    df = pd.read_parquet('/tmp/airflow_dq_processing/cleaned_customers.parquet')
    completeness = 1.0 - (df.isnull().sum().sum() / (df.shape[0] * df.shape[1]))
    validity = (df['age'] >= 18).mean()
    consistency = (df['income'] >= 0).mean()
    dq_scores = {
        'completeness': completeness,
        'validity': validity,
        'consistency': consistency,
    }
    kwargs['ti'].xcom_push(key='dq_scores', value=dq_scores)

def feature_engineering(**kwargs):
    df = pd.read_parquet('/tmp/airflow_dq_processing/cleaned_customers.parquet')
    df_featured = df.copy()
    df_featured['income_bucket'] = pd.cut(df_featured['income'], bins=5, labels=['Low', 'Medium-Low', 'Medium', 'Medium-High', 'High'])
    df_featured['age_group'] = pd.cut(df_featured['age'], bins=[18, 30, 40, 50, 60, 80], labels=['18-29', '30-39', '40-49', '50-59', '60+'])
    df_featured.to_parquet('/tmp/airflow_dq_processing/final_customers.parquet')

def save_and_report(**kwargs):
    ti = kwargs['ti']
    dq_scores = ti.xcom_pull(key='dq_scores', task_ids='calculate_quality_score')
    df_final = pd.read_parquet('/tmp/airflow_dq_processing/final_customers.parquet')
    timestamp = datetime.now().strftime('%Y%m%d_%H%M%S')
    csv_path = f'/tmp/airflow_dq_processing/cleaned_customers_{timestamp}.csv'
    report_path = f'/tmp/airflow_dq_processing/dq_report_{timestamp}.json'
    df_final.to_csv(csv_path, index=False)
    with open(report_path, 'w') as f:
        json.dump(dq_scores, f, indent=4)
    print(f"CSV saved to: {csv_path}")
    print(f"DQ report saved to: {report_path}")

with DAG(
    'customer_data_quality_scoring_dag',
    default_args=default_args,
    description='Customer Data Quality Scoring Pipeline',
    schedule_interval=None,
    start_date=days_ago(1),
    catchup=False,
    tags=['data_quality'],
) as dag:

    generate_synthetic_data_task = PythonOperator(
        task_id='generate_synthetic_data',
        python_callable=generate_synthetic_data,
        retries=1,
        retry_delay=timedelta(minutes=5),
    )

    explore_raw_data_task = PythonOperator(
        task_id='explore_raw_data',
        python_callable=explore_raw_data,
        retries=1,
        retry_delay=timedelta(minutes=5),
    )

    clean_data_task = PythonOperator(
        task_id='clean_data',
        python_callable=clean_data,
        retries=1,
        retry_delay=timedelta(minutes=5),
    )

    calculate_quality_score_task = PythonOperator(
        task_id='calculate_quality_score',
        python_callable=calculate_quality_score,
        retries=1,
        retry_delay=timedelta(minutes=5),
    )

    feature_engineering_task = PythonOperator(
        task_id='feature_engineering',
        python_callable=feature_engineering,
        retries=1,
        retry_delay=timedelta(minutes=5),
    )

    save_and_report_task = PythonOperator(
        task_id='save_and_report',
        python_callable=save_and_report,
        retries=1,
        retry_delay=timedelta(minutes=5),
    )

    generate_synthetic_data_task >> explore_raw_data_task
    generate_synthetic_data_task >> clean_data_task
    clean_data_task >> calculate_quality_score_task
    clean_data_task >> feature_engineering_task
    calculate_quality_score_task >> save_and_report_task
    feature_engineering_task >> save_and_report_task