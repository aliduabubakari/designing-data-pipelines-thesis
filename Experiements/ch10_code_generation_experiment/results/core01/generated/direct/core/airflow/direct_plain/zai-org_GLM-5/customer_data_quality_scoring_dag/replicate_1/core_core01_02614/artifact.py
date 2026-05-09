"""
Customer Data Quality Scoring Pipeline DAG

This DAG generates synthetic customer data, cleans it, computes data-quality scores,
engineers features, and saves final outputs plus a quality report.
"""

import json
import os
from datetime import datetime, timedelta
from pathlib import Path

import numpy as np
import pandas as pd

from airflow import DAG
from airflow.operators.python import PythonOperator

# Constants
PROCESSING_DIR = '/tmp/airflow_dq_processing'
RAW_CUSTOMERS_PATH = os.path.join(PROCESSING_DIR, 'raw_customers.parquet')
CLEANED_CUSTOMERS_PATH = os.path.join(PROCESSING_DIR, 'cleaned_customers.parquet')
FINAL_CUSTOMERS_PATH = os.path.join(PROCESSING_DIR, 'final_customers.parquet')

# Default arguments for all tasks
default_args = {
    'owner': 'airflow',
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}


def _ensure_directory_exists():
    """Ensure the processing directory exists."""
    Path(PROCESSING_DIR).mkdir(parents=True, exist_ok=True)


def generate_synthetic_data(**kwargs):
    """Generate synthetic customer records."""
    _ensure_directory_exists()

    num_rows = 3500
    np.random.seed(42)

    # Generate synthetic customer data
    customer_ids = [f'CUST_{i:05d}' for i in range(1, num_rows + 1)]
    first_names = np.random.choice(
        ['John', 'Jane', 'Mike', 'Sarah', 'David', 'Emily', 'Chris', 'Lisa'],
        num_rows
    )
    last_names = np.random.choice(
        ['Smith', 'Johnson', 'Williams', 'Brown', 'Jones', 'Garcia', 'Miller', 'Davis'],
        num_rows
    )
    emails = [
        f'{first.lower()}.{last.lower()}@example.com'
        for first, last in zip(first_names, last_names)
    ]
    ages = np.random.randint(18, 80, num_rows)
    incomes = np.random.randint(20000, 150000, num_rows)
    signup_dates = pd.date_range(start='2020-01-01', periods=num_rows, freq='D')

    # Create base DataFrame
    df = pd.DataFrame({
        'customer_id': customer_ids,
        'first_name': first_names,
        'last_name': last_names,
        'email': emails,
        'age': ages,
        'income': incomes,
        'signup_date': signup_dates,
        'country': np.random.choice(['USA', 'Canada', 'UK', None], num_rows),
        'status': np.random.choice(['active', 'inactive', 'pending', ''], num_rows)
    })

    # Introduce data quality issues for cleaning step
    df.loc[df.sample(frac=0.05).index, 'email'] = None
    df.loc[df.sample(frac=0.03).index, 'age'] = -1
    df.loc[df.sample(frac=0.02).index, 'income'] = None

    df.to_parquet(RAW_CUSTOMERS_PATH)
    print(f"Generated {num_rows} synthetic customer records at {RAW_CUSTOMERS_PATH}")
    return RAW_CUSTOMERS_PATH


def explore_raw_data(**kwargs):
    """Perform exploratory analysis on the raw customer data."""
    df = pd.read_parquet(RAW_CUSTOMERS_PATH)

    # Basic exploratory analysis
    print(f"Raw data shape: {df.shape}")
    print(f"Columns: {df.columns.tolist()}")
    print(f"Data types:\n{df.dtypes}")
    print(f"Missing values:\n{df.isnull().sum()}")
    print(f"Basic statistics:\n{df.describe()}")

    # Additional exploration
    print(f"\nUnique countries: {df['country'].unique()}")
    print(f"Status distribution:\n{df['status'].value_counts()}")

    print("Exploratory analysis completed successfully")


def clean_data(**kwargs):
    """Clean and standardize the raw customer dataset."""
    df = pd.read_parquet(RAW_CUSTOMERS_PATH)

    # 1. Handle missing emails
    df['email'] = df['email'].fillna('unknown@example.com')

    # 2. Fix invalid ages (negative values)
    median_age = df.loc[df['age'] >= 0, 'age'].median()
    df.loc[df['age'] < 0, 'age'] = median_age

    # 3. Handle missing incomes
    median_income = df['income'].median()
    df['income'] = df['income'].fillna(median_income)

    # 4. Standardize country
    df['country'] = df['country'].fillna('Unknown')

    # 5. Standardize status (replace empty strings)
    df['status'] = df['status'].replace('', 'unknown')

    # 6. Remove duplicates based on customer_id
    df = df.drop_duplicates(subset=['customer_id'])

    # 7. Ensure consistent data types
    df['age'] = df['age'].astype(int)
    df['income'] = df['income'].astype(int)

    df.to_parquet(CLEANED_CUSTOMERS_PATH)
    print(f"Cleaned data saved to {CLEANED_CUSTOMERS_PATH}")
    print(f"Final shape: {df.shape}")
    return CLEANED_CUSTOMERS_PATH


def calculate_quality_score(**kwargs):
    """Compute completeness, validity, and consistency scores for the cleaned data."""
    df = pd.read_parquet(CLEANED_CUSTOMERS_PATH)

    # Calculate completeness score (ratio of non-null values)
    total_cells = df.shape[0] * df.shape[1]
    non_null_cells = total_cells - df.isnull().sum().sum()
    completeness = non_null_cells / total_cells

    # Calculate validity score (percentage of valid values)
    valid_emails = df['email'].str.contains('@', na=False).sum() / len(df)
    valid_ages = (df['age'] >= 0).sum() / len(df)
    valid_incomes = (df['income'] > 0).sum() / len(df)
    validity = (valid_emails + valid_ages + valid_incomes) / 3

    # Calculate consistency score
    valid_statuses = ['active', 'inactive', 'pending', 'unknown']
    consistent_status = df['status'].isin(valid_statuses).sum() / len(df)
    consistency = consistent_status

    # Overall quality score
    overall_score = (completeness + validity + consistency) / 3

    dq_scores = {
        'completeness': round(completeness, 4),
        'validity': round(validity, 4),
        'consistency': round(consistency, 4),
        'overall_score': round(overall_score, 4),
        'row_count': int(len(df)),
        'column_count': int(len(df.columns))
    }

    # Push to XCom for downstream tasks
    kwargs['ti'].xcom_push(key='dq_scores', value=dq_scores)
    print(f"Data quality scores: {dq_scores}")
    return dq_scores


def feature_engineering(**kwargs):
    """Derive additional customer features from the cleaned data."""
    df = pd.read_parquet(CLEANED_CUSTOMERS_PATH)

    # 1. Age group categorization
    df['age_group'] = pd.cut(
        df['age'],
        bins=[0, 25, 35, 50, 65, 100],
        labels=['18-25', '26-35', '36-50', '51-65', '65+']
    )

    # 2. Income bracket categorization
    df['income_bracket'] = pd.cut(
        df['income'],
        bins=[0, 30000, 60000, 100000, 200000],
        labels=['Low', 'Medium', 'High', 'Very High']
    )

    # 3. Customer tenure (days since signup)
    current_date = pd.Timestamp.now()
    df['customer_tenure_days'] = (current_date - df['signup_date']).dt.days

    # 4. Email domain extraction
    df['email_domain'] = df['email'].str.split('@').str[1]

    # 5. Full name concatenation
    df['full_name'] = df['first_name'] + ' ' + df['last_name']

    # 6. Is active customer flag
    df['is_active'] = (df['status'] == 'active').astype(int)

    df.to_parquet(FINAL_CUSTOMERS_PATH)
    print(f"Feature-engineered data saved to {FINAL_CUSTOMERS_PATH}")
    print(f"Final columns: {df.columns.tolist()}")
    return FINAL_CUSTOMERS_PATH


def save_and_report(**kwargs):
    """Save final outputs and produce a data-quality report."""
    ti = kwargs['ti']

    # Pull DQ scores from XCom
    dq_scores = ti.xcom_pull(task_ids='calculate_quality_score', key='dq_scores')

    # Read final customers data
    df = pd.read_parquet(FINAL_CUSTOMERS_PATH)

    # Generate timestamp for filenames
    timestamp = datetime.now().strftime('%Y%m%d_%H%M%S')

    # Save CSV export
    csv_path = os.path.join(PROCESSING_DIR, f'cleaned_customers_{timestamp}.csv')
    df.to_csv(csv_path, index=False)
    print(f"CSV export saved to {csv_path}")

    # Generate DQ report
    report = {
        'report_timestamp': datetime.now().isoformat(),
        'pipeline_name': 'customer_dq_scoring_pipeline',
        'data_quality_scores': dq_scores,
        'row_count': int(len(df)),
        'column_count': int(len(df.columns)),
        'columns': df.columns.tolist(),
        'file_paths': {
            'raw_customers': RAW_CUSTOMERS_PATH,
            'cleaned_customers': CLEANED_CUSTOMERS_PATH,
            'final_customers': FINAL_CUSTOMERS_PATH,
            'csv_export': csv_path
        }
    }

    report_path = os.path.join(PROCESSING_DIR, f'dq_report_{timestamp}.json')
    with open(report_path, 'w') as f:
        json.dump(report, f, indent=2, default=str)
    print(f"Data quality report saved to {report_path}")

    return report_path


with DAG(
    dag_id='customer_data_quality_scoring_dag',
    default_args=default_args,
    description='Generate synthetic customer data, clean it, compute data-quality scores, '
                'engineer features, and save final outputs plus a quality report.',
    schedule_interval=None,
    catchup=False,
    start_date=datetime(2024, 1, 1),
    tags=['data_quality', 'customer', 'batch'],
) as dag:

    # Task definitions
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

    # Define explicit dependencies
    # Fan-out from generate_synthetic_data to explore_raw_data and clean_data
    generate_synthetic_data_task >> [explore_raw_data_task, clean_data_task]

    # Fan-out from clean_data to calculate_quality_score and feature_engineering
    clean_data_task >> [calculate_quality_score_task, feature_engineering_task]

    # Fan-in to save_and_report from both calculate_quality_score and feature_engineering
    [calculate_quality_score_task, feature_engineering_task] >> save_and_report_task