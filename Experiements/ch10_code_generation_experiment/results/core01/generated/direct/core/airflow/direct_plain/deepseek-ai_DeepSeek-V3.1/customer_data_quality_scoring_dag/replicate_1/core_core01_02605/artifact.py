from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.empty import EmptyOperator
import pandas as pd
import numpy as np
import json
import os

default_args = {
    'owner': 'airflow',
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

def generate_synthetic_data(**kwargs):
    num_rows = 3500
    df = pd.DataFrame({
        'customer_id': range(1, num_rows + 1),
        'name': [f'Customer_{i}' for i in range(1, num_rows + 1)],
        'email': [f'customer_{i}@example.com' for i in range(1, num_rows + 1)],
        'age': np.random.randint(18, 80, num_rows),
        'income': np.random.normal(50000, 15000, num_rows).astype(int),
        'signup_date': pd.date_range('2020-01-01', periods=num_rows, freq='D')
    })
    os.makedirs('/tmp/airflow_dq_processing', exist_ok=True)
    df.to_parquet('/tmp/airflow_dq_processing/raw_customers.parquet')

def explore_raw_data(**kwargs):
    df = pd.read_parquet('/tmp/airflow_dq_processing/raw_customers.parquet')
    print(f"Raw data shape: {df.shape}")
    print(df.info())
    print(df.describe())

def clean_data(**kwargs):
    df = pd.read_parquet('/tmp/airflow_dq_processing/raw_customers.parquet')
    df_clean = df.dropna()
    df_clean['email'] = df_clean['email'].str.lower()
    df_clean['age'] = df_clean['age'].clip(18, 100)
    df_clean.to_parquet('/tmp/airflow_dq_processing/cleaned_customers.parquet')

def calculate_quality_score(**kwargs):
    df = pd.read_parquet('/tmp/airflow_dq_processing/cleaned_customers.parquet')
    completeness = 1.0 - (df.isnull().sum().sum() / (df.shape[0] * df.shape[1]))
    validity = (df['age'] >= 18).mean()
    consistency = (df['income'] > 0).mean()
    dq_scores = {
        'completeness': completeness,
        'validity': validity,
        'consistency': consistency
    }
    kwargs['ti'].xcom_push(key='dq_scores', value=dq_scores)

def feature_engineering(**kwargs):
    df = pd.read_parquet('/tmp/airflow_dq_processing/cleaned_customers.parquet')
    df['income_category'] = pd.cut(df['income'], bins=[0, 30000, 60000, 90000, np.inf], labels=['Low', 'Medium', 'High', 'Very High'])
    df['age_group'] = pd.cut(df['age'], bins=[0, 25, 35, 45, 55, 65, np.inf], labels=['18-25', '26-35', '36-45', '46-55', '56-65', '65+'])
    df.to_parquet('/tmp/airflow_dq_processing/final_customers.parquet')

def save_and_report(**kwargs):
    ti = kwargs['ti']
    dq_scores = ti.xcom_pull(task_ids='calculate_quality_score', key='dq_scores')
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
    start_date=datetime(2023, 1, 1),
    catchup=False,
    tags=['data_quality'],
) as dag:

    start = EmptyOperator(task_id='start')
    
    generate_synthetic_data_task = PythonOperator(
        task_id='generate_synthetic_data',
        python_callable=generate_synthetic_data,
    )
    
    explore_raw_data_task = PythonOperator(
        task_id='explore_raw_data',
        python_callable=explore_raw_data,
    )
    
    clean_data_task = PythonOperator(
        task_id='clean_data',
        python_callable=clean_data,
    )
    
    calculate_quality_score_task = PythonOperator(
        task_id='calculate_quality_score',
        python_callable=calculate_quality_score,
    )
    
    feature_engineering_task = PythonOperator(
        task_id='feature_engineering',
        python_callable=feature_engineering,
    )
    
    save_and_report_task = PythonOperator(
        task_id='save_and_report',
        python_callable=save_and_report,
    )
    
    end = EmptyOperator(task_id='end')
    
    start >> generate_synthetic_data_task
    generate_synthetic_data_task >> explore_raw_data_task
    generate_synthetic_data_task >> clean_data_task
    clean_data_task >> calculate_quality_score_task
    clean_data_task >> feature_engineering_task
    [calculate_quality_score_task, feature_engineering_task] >> save_and_report_task
    save_and_report_task >> end