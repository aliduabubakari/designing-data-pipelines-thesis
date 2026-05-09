import json
import os
import pandas as pd
import numpy as np
from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.empty import EmptyOperator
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

def generate_synthetic_data(num_rows=3500):
    """Generate synthetic customer records."""
    output_path = '/tmp/airflow_dq_processing/raw_customers.parquet'
    os.makedirs(os.path.dirname(output_path), exist_ok=True)
    
    np.random.seed(42)
    data = {
        'customer_id': range(1, num_rows + 1),
        'name': [f'Customer_{i}' for i in range(1, num_rows + 1)],
        'email': [f'customer_{i}@example.com' for i in range(1, num_rows + 1)],
        'age': np.random.randint(18, 80, size=num_rows),
        'income': np.random.normal(50000, 15000, size=num_rows).astype(int),
        'signup_date': pd.date_range(start='2020-01-01', periods=num_rows, freq='D').tolist(),
        'country': np.random.choice(['USA', 'Canada', 'UK', 'Germany', 'France'], size=num_rows),
        'active': np.random.choice([True, False], size=num_rows, p=[0.7, 0.3])
    }
    df = pd.DataFrame(data)
    df.to_parquet(output_path, index=False)
    print(f"Generated {num_rows} synthetic customer records at {output_path}")

def explore_raw_data():
    """Perform exploratory analysis on the raw customer data."""
    input_path = '/tmp/airflow_dq_processing/raw_customers.parquet'
    if not os.path.exists(input_path):
        raise FileNotFoundError(f"Raw data file not found: {input_path}")
    
    df = pd.read_parquet(input_path)
    print("=== Raw Data Exploration ===")
    print(f"Shape: {df.shape}")
    print(f"Columns: {list(df.columns)}")
    print(df.head())
    print(df.describe())
    print("Missing values:")
    print(df.isnull().sum())
    print("Data types:")
    print(df.dtypes)
    print("=== End Exploration ===")

def clean_data():
    """Clean and standardize the raw customer dataset."""
    input_path = '/tmp/airflow_dq_processing/raw_customers.parquet'
    output_path = '/tmp/airflow_dq_processing/cleaned_customers.parquet'
    
    if not os.path.exists(input_path):
        raise FileNotFoundError(f"Raw data file not found: {input_path}")
    
    df = pd.read_parquet(input_path)
    
    # Basic cleaning steps
    # Remove duplicates
    df = df.drop_duplicates(subset=['customer_id'])
    
    # Standardize country names
    country_mapping = {'USA': 'United States', 'UK': 'United Kingdom'}
    df['country'] = df['country'].replace(country_mapping)
    
    # Handle missing values (if any)
    df = df.fillna({'age': df['age'].median(), 'income': df['income'].median()})
    
    # Ensure data types
    df['customer_id'] = df['customer_id'].astype(int)
    df['age'] = df['age'].astype(int)
    df['income'] = df['income'].astype(int)
    df['signup_date'] = pd.to_datetime(df['signup_date'])
    
    os.makedirs(os.path.dirname(output_path), exist_ok=True)
    df.to_parquet(output_path, index=False)
    print(f"Cleaned data saved to {output_path}")
    print(f"Cleaned shape: {df.shape}")

def calculate_quality_score():
    """Compute completeness, validity, and consistency scores for the cleaned data."""
    input_path = '/tmp/airflow_dq_processing/cleaned_customers.parquet'
    
    if not os.path.exists(input_path):
        raise FileNotFoundError(f"Cleaned data file not found: {input_path}")
    
    df = pd.read_parquet(input_path)
    
    # Calculate completeness score
    total_cells = df.size
    missing_cells = df.isnull().sum().sum()
    completeness_score = 1 - (missing_cells / total_cells) if total_cells > 0 else 0
    
    # Calculate validity score (example: age between 18 and 100)
    valid_age = df['age'].between(18, 100).sum()
    age_validity_score = valid_age / len(df) if len(df) > 0 else 0
    
    # Calculate consistency score (example: income should be positive)
    consistent_income = (df['income'] > 0).sum()
    income_consistency_score = consistent_income / len(df) if len(df) > 0 else 0
    
    # Overall score (weighted average)
    overall_score = 0.4 * completeness_score + 0.3 * age_validity_score + 0.3 * income_consistency_score
    
    dq_scores = {
        'completeness': round(completeness_score, 4),
        'age_validity': round(age_validity_score, 4),
        'income_consistency': round(income_consistency_score, 4),
        'overall_score': round(overall_score, 4),
        'total_records': len(df),
        'timestamp': datetime.now().isoformat()
    }
    
    # Push scores to XCom
    from airflow.operators.python import get_current_context
    context = get_current_context()
    ti = context['ti']
    ti.xcom_push(key='dq_scores', value=dq_scores)
    
    print(f"Data Quality Scores: {dq_scores}")
    return dq_scores

def feature_engineering():
    """Derive additional customer features from the cleaned data."""
    input_path = '/tmp/airflow_dq_processing/cleaned_customers.parquet'
    output_path = '/tmp/airflow_dq_processing/final_customers.parquet'
    
    if not os.path.exists(input_path):
        raise FileNotFoundError(f"Cleaned data file not found: {input_path}")
    
    df = pd.read_parquet(input_path)
    
    # Feature engineering examples
    # 1. Age group
    bins = [0, 25, 35, 45, 55, 65, 100]
    labels = ['18-25', '26-35', '36-45', '46-55', '56-65', '66+']
    df['age_group'] = pd.cut(df['age'], bins=bins, labels=labels, right=False)
    
    # 2. Income category
    income_bins = [0, 30000, 60000, 90000, 120000, float('inf')]
    income_labels = ['Low', 'Lower-Middle', 'Middle', 'Upper-Middle', 'High']
    df['income_category'] = pd.cut(df['income'], bins=income_bins, labels=income_labels, right=False)
    
    # 3. Customer tenure in days
    df['tenure_days'] = (datetime.now() - df['signup_date']).dt.days
    
    # 4. Is high value customer (income > 75000 and active)
    df['is_high_value'] = (df['income'] > 75000) & (df['active'] == True)
    
    os.makedirs(os.path.dirname(output_path), exist_ok=True)
    df.to_parquet(output_path, index=False)
    print(f"Feature-engineered data saved to {output_path}")
    print(f"New columns added: {list(set(df.columns) - {'customer_id', 'name', 'email', 'age', 'income', 'signup_date', 'country', 'active'})}")

def save_and_report():
    """Save final outputs and produce a data-quality report."""
    from airflow.operators.python import get_current_context
    import uuid
    
    context = get_current_context()
    ti = context['ti']
    
    # Get DQ scores from XCom
    dq_scores = ti.xcom_pull(task_ids='calculate_quality_score', key='dq_scores')
    
    # Load final customers data
    final_data_path = '/tmp/airflow_dq_processing/final_customers.parquet'
    if not os.path.exists(final_data_path):
        raise FileNotFoundError(f"Final data file not found: {final_data_path}")
    
    df_final = pd.read_parquet(final_data_path)
    
    # Save cleaned data as CSV (with timestamp)
    timestamp = datetime.now().strftime('%Y%m%d_%H%M%S')
    csv_path = f'/tmp/airflow_dq_processing/cleaned_customers_{timestamp}.csv'
    df_final.to_csv(csv_path, index=False)
    print(f"CSV export saved to {csv_path}")
    
    # Create and save DQ report
    report = {
        'pipeline': 'customer_data_quality_scoring_dag',
        'execution_time': datetime.now().isoformat(),
        'data_quality_scores': dq_scores,
        'summary_statistics': {
            'total_customers': len(df_final),
            'active_customers': df_final['active'].sum(),
            'high_value_customers': df_final['is_high_value'].sum(),
            'average_income': float(df_final['income'].mean()),
            'average_age': float(df_final['age'].mean())
        },
        'output_files': {
            'final_parquet': final_data_path,
            'csv_export': csv_path
        }
    }
    
    report_path = f'/tmp/airflow_dq_processing/dq_report_{timestamp}.json'
    with open(report_path, 'w') as f:
        json.dump(report, f, indent=2)
    
    print(f"DQ report saved to {report_path}")
    print(f"Report summary: {report['summary_statistics']}")

with DAG(
    dag_id='customer_data_quality_scoring_dag',
    default_args=default_args,
    description='Generate synthetic customer data, clean it, compute data-quality scores, engineer features, and save final outputs plus a quality report.',
    schedule_interval=None,  # Not specified in requirements
    start_date=datetime(2023, 1, 1),
    catchup=False,
    tags=['data_quality', 'customer_data', 'scoring'],
) as dag:
    
    # Start task
    start = EmptyOperator(task_id='start')
    
    # Task 1: Generate synthetic data
    generate_data = PythonOperator(
        task_id='generate_synthetic_data',
        python_callable=generate_synthetic_data,
        op_kwargs={'num_rows': 3500},
    )
    
    # Sensor to ensure raw data file exists before exploration
    raw_data_sensor = FileSensor(
        task_id='wait_for_raw_data',
        filepath='/tmp/airflow_dq_processing/raw_customers.parquet',
        poke_interval=30,
        timeout=300,
        mode='poke',
    )
    
    # Task 2: Explore raw data (observational only)
    explore_data = PythonOperator(
        task_id='explore_raw_data',
        python_callable=explore_raw_data,
    )
    
    # Task 3: Clean data
    clean_data_task = PythonOperator(
        task_id='clean_data',
        python_callable=clean_data,
    )
    
    # Sensor to ensure cleaned data file exists
    cleaned_data_sensor = FileSensor(
        task_id='wait_for_cleaned_data',
        filepath='/tmp/airflow_dq_processing/cleaned_customers.parquet',
        poke_interval=30,
        timeout=300,
        mode='poke',
    )
    
    # Task 4: Calculate quality score
    calculate_score = PythonOperator(
        task_id='calculate_quality_score',
        python_callable=calculate_quality_score,
    )
    
    # Task 5: Feature engineering
    feature_engineering_task = PythonOperator(
        task_id='feature_engineering',
        python_callable=feature_engineering,
    )
    
    # Task 6: Save and report
    save_report = PythonOperator(
        task_id='save_and_report',
        python_callable=save_and_report,
    )
    
    # End task
    end = EmptyOperator(task_id='end')
    
    # Define dependencies
    start >> generate_data
    
    # Fan-out: generate_data triggers both exploration and cleaning
    generate_data >> raw_data_sensor
    raw_data_sensor >> explore_data
    generate_data >> clean_data_task
    
    # Fan-in: both quality scoring and feature engineering depend on cleaned data
    clean_data_task >> cleaned_data_sensor
    cleaned_data_sensor >> [calculate_score, feature_engineering_task]
    
    # Both branches converge on save_and_report
    [calculate_score, feature_engineering_task] >> save_report >> end