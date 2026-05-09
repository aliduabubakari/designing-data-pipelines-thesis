import json
import os
import pandas as pd
import numpy as np
from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator, BranchPythonOperator
from airflow.operators.dummy import DummyOperator
from airflow.sensors.filesystem import FileSensor
from airflow.exceptions import AirflowSkipException

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

def generate_synthetic_data(**context):
    """Generate synthetic customer records and save as Parquet."""
    num_rows = 3500
    output_path = '/tmp/airflow_dq_processing/raw_customers.parquet'
    os.makedirs(os.path.dirname(output_path), exist_ok=True)
    
    np.random.seed(42)
    data = {
        'customer_id': np.arange(1, num_rows + 1),
        'name': np.random.choice(['Alice', 'Bob', 'Charlie', 'Diana', 'Eve', None], num_rows),
        'email': [f'user{i}@example.com' if np.random.rand() > 0.1 else None for i in range(num_rows)],
        'age': np.random.randint(18, 80, num_rows),
        'age': np.where(np.random.rand(num_rows) > 0.95, -1, np.random.randint(18, 80, num_rows)),
        'signup_date': pd.date_range('2020-01-01', periods=num_rows, freq='D').tolist(),
        'purchase_amount': np.random.exponential(100, num_rows).round(2),
        'country': np.random.choice(['USA', 'Canada', 'UK', 'Germany', 'France', None], num_rows),
    }
    df = pd.DataFrame(data)
    df.to_parquet(output_path, index=False)
    context['ti'].xcom_push(key='raw_data_path', value=output_path)
    print(f"Generated {num_rows} synthetic records at {output_path}")

def explore_raw_data(**context):
    """Perform exploratory analysis on raw customer data."""
    raw_data_path = context['ti'].xcom_pull(task_ids='generate_synthetic_data', key='raw_data_path')
    if not raw_data_path:
        raw_data_path = '/tmp/airflow_dq_processing/raw_customers.parquet'
    
    if not os.path.exists(raw_data_path):
        raise FileNotFoundError(f"Raw data file not found: {raw_data_path}")
    
    df = pd.read_parquet(raw_data_path)
    print("Exploratory Analysis:")
    print(f"Shape: {df.shape}")
    print(f"Columns: {list(df.columns)}")
    print(df.describe(include='all'))
    print("Missing values:")
    print(df.isnull().sum())

def clean_data(**context):
    """Clean and standardize the raw customer dataset."""
    raw_data_path = context['ti'].xcom_pull(task_ids='generate_synthetic_data', key='raw_data_path')
    if not raw_data_path:
        raw_data_path = '/tmp/airflow_dq_processing/raw_customers.parquet'
    
    if not os.path.exists(raw_data_path):
        raise FileNotFoundError(f"Raw data file not found: {raw_data_path}")
    
    df = pd.read_parquet(raw_data_path)
    
    # Cleaning steps
    df['name'] = df['name'].fillna('Unknown')
    df['email'] = df['email'].fillna('unknown@example.com')
    df['age'] = df['age'].apply(lambda x: x if x > 0 else np.nan)
    df['age'] = df['age'].fillna(df['age'].median())
    df['country'] = df['country'].fillna('Unknown')
    
    output_path = '/tmp/airflow_dq_processing/cleaned_customers.parquet'
    df.to_parquet(output_path, index=False)
    context['ti'].xcom_push(key='cleaned_data_path', value=output_path)
    print(f"Cleaned data saved to {output_path}")

def calculate_quality_score(**context):
    """Compute completeness, validity, and consistency scores for cleaned data."""
    cleaned_data_path = context['ti'].xcom_pull(task_ids='clean_data', key='cleaned_data_path')
    if not cleaned_data_path:
        cleaned_data_path = '/tmp/airflow_dq_processing/cleaned_customers.parquet'
    
    if not os.path.exists(cleaned_data_path):
        raise FileNotFoundError(f"Cleaned data file not found: {cleaned_data_path}")
    
    df = pd.read_parquet(cleaned_data_path)
    
    # Calculate scores
    completeness = (1 - df.isnull().sum().sum() / (df.shape[0] * df.shape[1])) * 100
    
    validity_age = (df['age'] >= 18).sum() / len(df) * 100
    validity_email = df['email'].str.contains('@').sum() / len(df) * 100
    validity = (validity_age + validity_email) / 2
    
    # Simple consistency check: age should be integer
    consistency_age = df['age'].apply(lambda x: x == int(x)).sum() / len(df) * 100
    consistency = consistency_age
    
    dq_scores = {
        'completeness': round(completeness, 2),
        'validity': round(validity, 2),
        'consistency': round(consistency, 2),
        'overall_score': round((completeness + validity + consistency) / 3, 2)
    }
    
    context['ti'].xcom_push(key='dq_scores', value=dq_scores)
    print(f"Data Quality Scores: {dq_scores}")
    return dq_scores

def feature_engineering(**context):
    """Derive additional customer features from cleaned data."""
    cleaned_data_path = context['ti'].xcom_pull(task_ids='clean_data', key='cleaned_data_path')
    if not cleaned_data_path:
        cleaned_data_path = '/tmp/airflow_dq_processing/cleaned_customers.parquet'
    
    if not os.path.exists(cleaned_data_path):
        raise FileNotFoundError(f"Cleaned data file not found: {cleaned_data_path}")
    
    df = pd.read_parquet(cleaned_data_path)
    
    # Feature engineering
    df['age_group'] = pd.cut(df['age'], bins=[0, 25, 40, 60, 100], labels=['Young', 'Adult', 'Middle-aged', 'Senior'])
    df['purchase_category'] = pd.cut(df['purchase_amount'], bins=[0, 50, 200, 500, float('inf')], 
                                     labels=['Low', 'Medium', 'High', 'Very High'])
    df['signup_year'] = pd.to_datetime(df['signup_date']).dt.year
    df['customer_tenure_days'] = (datetime.now() - pd.to_datetime(df['signup_date'])).dt.days
    
    output_path = '/tmp/airflow_dq_processing/final_customers.parquet'
    df.to_parquet(output_path, index=False)
    context['ti'].xcom_push(key='final_data_path', value=output_path)
    print(f"Feature-engineered data saved to {output_path}")
    return output_path

def save_and_report(**context):
    """Save final outputs and produce a data-quality report."""
    dq_scores = context['ti'].xcom_pull(task_ids='calculate_quality_score', key='dq_scores')
    final_data_path = context['ti'].xcom_pull(task_ids='feature_engineering', key='final_data_path')
    
    if not final_data_path:
        final_data_path = '/tmp/airflow_dq_processing/final_customers.parquet'
    
    if not os.path.exists(final_data_path):
        raise FileNotFoundError(f"Final data file not found: {final_data_path}")
    
    # Load final data
    df = pd.read_parquet(final_data_path)
    
    # Save CSV export
    timestamp = datetime.now().strftime('%Y%m%d_%H%M%S')
    csv_path = f'/tmp/airflow_dq_processing/cleaned_customers_{timestamp}.csv'
    df.to_csv(csv_path, index=False)
    print(f"CSV export saved to {csv_path}")
    
    # Create and save quality report
    report = {
        'timestamp': timestamp,
        'data_quality_scores': dq_scores,
        'dataset_statistics': {
            'num_records': len(df),
            'num_features': len(df.columns),
            'columns': list(df.columns)
        },
        'output_files': {
            'final_parquet': final_data_path,
            'csv_export': csv_path
        }
    }
    
    report_path = f'/tmp/airflow_dq_processing/dq_report_{timestamp}.json'
    with open(report_path, 'w') as f:
        json.dump(report, f, indent=2)
    
    print(f"Quality report saved to {report_path}")
    print(f"Report summary: {report['data_quality_scores']}")

with DAG(
    dag_id='customer_data_quality_scoring_dag',
    default_args=default_args,
    description='Generate synthetic customer data, clean it, compute data-quality scores, engineer features, and save final outputs plus a quality report.',
    schedule_interval=None,  # Unknown schedule
    start_date=datetime(2023, 1, 1),
    catchup=False,
    tags=['data_quality', 'customer_data'],
) as dag:
    
    # Sensors for file existence (optional but good practice)
    raw_data_sensor = FileSensor(
        task_id='check_raw_data_exists',
        filepath='/tmp/airflow_dq_processing/raw_customers.parquet',
        mode='reschedule',
        timeout=300,
        poke_interval=30,
    )
    
    cleaned_data_sensor = FileSensor(
        task_id='check_cleaned_data_exists',
        filepath='/tmp/airflow_dq_processing/cleaned_customers.parquet',
        mode='reschedule',
        timeout=300,
        poke_interval=30,
    )
    
    # Task definitions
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
    
    # Set up dependencies
    generate_synthetic_data_task >> [explore_raw_data_task, clean_data_task]
    clean_data_task >> [calculate_quality_score_task, feature_engineering_task]
    [calculate_quality_score_task, feature_engineering_task] >> save_and_report_task