import os
import json
import logging
import pandas as pd
import numpy as np
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.python import PythonOperator

logger = logging.getLogger(__name__)


def generate_synthetic_data(**kwargs):
    num_rows = kwargs.get('num_rows', 3500)
    output_path = '/tmp/airflow_dq_processing/raw_customers.parquet'
    os.makedirs(os.path.dirname(output_path), exist_ok=True)

    df = pd.DataFrame({
        'customer_id': range(1, num_rows + 1),
        'name': [f'Customer_{i}' for i in range(1, num_rows + 1)],
        'email': [f'customer{i}@example.com' for i in range(1, num_rows + 1)],
        'age': np.random.randint(18, 80, num_rows),
        'signup_date': pd.date_range('2020-01-01', periods=num_rows, freq='D')
    })
    df.to_parquet(output_path, index=False)
    logger.info("Generated %d synthetic customer records.", num_rows)


def explore_raw_data(**kwargs):
    input_path = '/tmp/airflow_dq_processing/raw_customers.parquet'
    df = pd.read_parquet(input_path)
    logger.info("Explored raw data: shape=%s, columns=%s", df.shape, list(df.columns))


def clean_data(**kwargs):
    input_path = '/tmp/airflow_dq_processing/raw_customers.parquet'
    output_path = '/tmp/airflow_dq_processing/cleaned_customers.parquet'
    os.makedirs(os.path.dirname(output_path), exist_ok=True)

    df = pd.read_parquet(input_path)
    df = df.dropna(subset=['email', 'age'])
    df['email'] = df['email'].str.lower().str.strip()
    df.to_parquet(output_path, index=False)
    logger.info("Data cleaned and standardized.")


def calculate_quality_score(**kwargs):
    input_path = '/tmp/airflow_dq_processing/cleaned_customers.parquet'
    df = pd.read_parquet(input_path)

    completeness = 1.0 - (df.isnull().sum().sum() / (df.shape[0] * df.shape[1]))
    validity = float(df['email'].str.contains(r'^[\w\.-]+@[\w\.-]+\.\w+$', regex=True).mean())

    scores = {
        'completeness': float(completeness),
        'validity': validity,
        'timestamp': datetime.now().isoformat()
    }
    kwargs['ti'].xcom_push(key='dq_scores', value=scores)
    logger.info("Quality scores calculated: %s", scores)


def feature_engineering(**kwargs):
    input_path = '/tmp/airflow_dq_processing/cleaned_customers.parquet'
    output_path = '/tmp/airflow_dq_processing/final_customers.parquet'
    os.makedirs(os.path.dirname(output_path), exist_ok=True)

    df = pd.read_parquet(input_path)
    df['age_group'] = pd.cut(df['age'], bins=[0, 25, 40, 60, 100], labels=['Young', 'Mid', 'Senior', 'Elder'])
    df['email_domain'] = df['email'].str.split('@').str[1]
    df.to_parquet(output_path, index=False)
    logger.info("Feature engineering completed.")


def save_and_report(**kwargs):
    ti = kwargs['ti']
    dq_scores = ti.xcom_pull(task_ids='calculate_quality_score', key='dq_scores')
    input_path = '/tmp/airflow_dq_processing/final_customers.parquet'
    os.makedirs('/tmp/airflow_dq_processing', exist_ok=True)

    df = pd.read_parquet(input_path)
    df.to_csv('/tmp/airflow_dq_processing/cleaned_customers_export.csv', index=False)

    report = {
        'quality_scores': dq_scores,
        'total_records': len(df),
        'generated_at': datetime.now().isoformat()
    }
    with open('/tmp/airflow_dq_processing/dq_report.json', 'w') as f:
        json.dump(report, f, indent=2)
    logger.info("Final outputs saved and quality report generated.")


default_args = {
    'owner': 'data_engineering',
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

with DAG(
    dag_id='customer_data_quality_scoring_dag',
    default_args=default_args,
    description='Customer Data Quality Scoring Pipeline',
    schedule_interval=None,
    catchup=False,
    start_date=datetime(2023, 1, 1),
    tags=['data_quality', 'batch'],
) as dag:

    t_generate = PythonOperator(
        task_id='generate_synthetic_data',
        python_callable=generate_synthetic_data,
        op_kwargs={'num_rows': 3500},
    )

    t_explore = PythonOperator(
        task_id='explore_raw_data',
        python_callable=explore_raw_data,
    )

    t_clean = PythonOperator(
        task_id='clean_data',
        python_callable=clean_data,
    )

    t_score = PythonOperator(
        task_id='calculate_quality_score',
        python_callable=calculate_quality_score,
    )

    t_feature = PythonOperator(
        task_id='feature_engineering',
        python_callable=feature_engineering,
    )

    t_save = PythonOperator(
        task_id='save_and_report',
        python_callable=save_and_report,
    )

    t_generate >> [t_explore, t_clean]
    t_clean >> [t_score, t_feature]
    [t_score, t_feature] >> t_save