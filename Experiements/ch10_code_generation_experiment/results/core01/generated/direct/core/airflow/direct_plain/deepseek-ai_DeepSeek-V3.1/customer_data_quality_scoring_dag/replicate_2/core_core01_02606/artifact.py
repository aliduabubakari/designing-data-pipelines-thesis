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
    data = {
        'customer_id': range(1, num_rows + 1),
        'name': [f'Customer_{i}' for i in range(1, num_rows + 1)],
        'email': [f'customer_{i}@example.com' for i in range(1, num_rows + 1)],
        'age': np.random.randint(18, 80, num_rows),
        'signup_date': pd.date_range(start='2020-01-01', periods=num_rows, freq='D').tolist(),
        'status': np.random.choice(['active', 'inactive'], num_rows, p=[0.8, 0.2])
    }
    df = pd.DataFrame(data)
    os.makedirs('/tmp/airflow_dq_processing', exist_ok=True)
    df.to_parquet('/tmp/airflow_dq_processing/raw_customers.parquet')

def explore_raw_data(**kwargs):
    df = pd.read_parquet('/tmp/airflow_dq_processing/raw_customers.parquet')
    print(f"Raw data shape: {df.shape}")
    print("Raw data info:")
    print(df.info())
    print("Raw data sample:")
    print(df.head())

def clean_data(**kwargs):
    df = pd.read_parquet('/tmp/airflow_dq_processing/raw_customers.parquet')
    df_cleaned = df.dropna()
    df_cleaned['email'] = df_cleaned['email'].str.lower()
    df_cleaned.to_parquet('/tmp/airflow_dq_processing/cleaned_customers.parquet')

def calculate_quality_score(**kwargs):
    df = pd.read_parquet('/tmp/airflow_dq_processing/cleaned_customers.parquet')
    completeness = df.notna().mean().to_dict()
    validity = {
        'email_valid': df['email'].str.contains('@').mean(),
        'age_valid': ((df['age'] >= 18) & (df['age'] <= 100)).mean()
    }
    consistency = {
        'signup_date_consistency': (df['signup_date'] >= '2020-01-01').mean()
    }
    dq_scores = {
        'completeness': completeness,
        'validity': validity,
        'consistency': consistency
    }
    kwargs['ti'].xcom_push(key='dq_scores', value=dq_scores)

def feature_engineering(**kwargs):
    df = pd.read_parquet('/tmp/airflow_dq_processing/cleaned_customers.parquet')
    df['days_since_signup'] = (datetime.now() - pd.to_datetime(df['signup_date'])).dt.days
    df['age_group'] = pd.cut(df['age'], bins=[0, 25, 50, 75, 100], labels=['0-25', '26-50', '51-75', '76-100'])
    df.to_parquet('/tmp/airflow_dq_processing/final_customers.parquet')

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
    
    print(f"CSV exported to: {csv_path}")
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