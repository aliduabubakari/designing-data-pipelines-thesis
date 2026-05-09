"""
Customer Data Quality Scoring Pipeline DAG

This DAG generates synthetic customer data, cleans it, computes data-quality scores,
engineers features, and saves final outputs plus a quality report.
"""

import json
from datetime import datetime, timedelta
from pathlib import Path

import numpy as np
import pandas as pd

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.utils.dates import days_ago


# Constants
PROCESSING_DIR = Path("/tmp/airflow_dq_processing")
RAW_CUSTOMERS_FILE = PROCESSING_DIR / "raw_customers.parquet"
CLEANED_CUSTOMERS_FILE = PROCESSING_DIR / "cleaned_customers.parquet"
FINAL_CUSTOMERS_FILE = PROCESSING_DIR / "final_customers.parquet"

# Default arguments
default_args = {
    'owner': 'data_quality',
    'depends_on_past': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}


def generate_synthetic_data(**context):
    """Generate synthetic customer records."""
    num_rows = 3500

    # Create processing directory if it doesn't exist
    PROCESSING_DIR.mkdir(parents=True, exist_ok=True)

    # Generate synthetic customer data
    np.random.seed(42)

    data = {
        'customer_id': list(range(1, num_rows + 1)),
        'first_name': [f'Customer_{i}' for i in range(1, num_rows + 1)],
        'last_name': [f'Last_{i}' for i in range(1, num_rows + 1)],
        'email': [f'customer{i}@example.com' for i in range(1, num_rows + 1)],
        'phone': [
            f'+1-555-{np.random.randint(100, 999)}-{np.random.randint(1000, 9999)}'
            for _ in range(num_rows)
        ],
        'age': np.random.randint(18, 80, num_rows).tolist(),
        'registration_date': pd.date_range(start='2020-01-01', periods=num_rows, freq='D').tolist(),
        'city': np.random.choice(['New York', 'Los Angeles', 'Chicago', 'Houston', 'Phoenix'], num_rows).tolist(),
        'state': np.random.choice(['NY', 'CA', 'IL', 'TX', 'AZ'], num_rows).tolist(),
        'country': ['USA'] * num_rows,
        'annual_income': np.random.randint(20000, 200000, num_rows).tolist(),
        'loyalty_points': np.random.randint(0, 10000, num_rows).tolist(),
    }

    # Introduce some data quality issues for demonstration
    missing_indices = np.random.choice(num_rows, size=int(num_rows * 0.05), replace=False)
    email_list = list(data['email'])
    phone_list = list(data['phone'])
    city_list = list(data['city'])

    for idx in missing_indices[:len(missing_indices) // 3]:
        email_list[idx] = None
    for idx in missing_indices[len(missing_indices) // 3:2 * len(missing_indices) // 3]:
        phone_list[idx] = None
    for idx in missing_indices[2 * len(missing_indices) // 3:]:
        city_list[idx] = None

    data['email'] = email_list
    data['phone'] = phone_list
    data['city'] = city_list

    df = pd.DataFrame(data)
    df.to_parquet(RAW_CUSTOMERS_FILE, index=False)

    print(f"Generated {num_rows} synthetic customer records to {RAW_CUSTOMERS_FILE}")
    return str(RAW_CUSTOMERS_FILE)


def explore_raw_data(**context):
    """Perform exploratory analysis on the raw customer data."""
    # Read the raw data
    df = pd.read_parquet(RAW_CUSTOMERS_FILE)

    # Perform exploratory analysis
    print("=== Raw Data Exploration ===")
    print(f"Shape: {df.shape}")
    print(f"\nColumn types:\n{df.dtypes}")
    print(f"\nMissing values:\n{df.isnull().sum()}")
    print(f"\nBasic statistics:\n{df.describe()}")

    # Check for duplicates
    duplicates = df.duplicated().sum()
    print(f"\nDuplicate rows: {duplicates}")

    # Check unique values for categorical columns
    for col in ['city', 'state', 'country']:
        if col in df.columns:
            print(f"\nUnique values in {col}: {df[col].nunique()}")

    print("\n=== Exploration Complete ===")
    return "exploration_complete"


def clean_data(**context):
    """Clean and standardize the raw customer dataset."""
    # Read the raw data
    df = pd.read_parquet(RAW_CUSTOMERS_FILE)

    print(f"Starting with {len(df)} records")

    # Remove duplicates
    df = df.drop_duplicates()
    print(f"After removing duplicates: {len(df)} records")

    # Standardize email format (lowercase)
    if 'email' in df.columns:
        df['email'] = df['email'].str.lower()

    # Standardize phone format
    if 'phone' in df.columns:
        df['phone'] = df['phone'].str.replace(r'[^\d+]', '', regex=True)

    # Fill missing values for categorical columns
    for col in ['city', 'state', 'country']:
        if col in df.columns:
            df[col] = df[col].fillna('Unknown')

    # For email and phone, mark as missing but keep record
    if 'email' in df.columns:
        df['email'] = df['email'].fillna('missing@example.com')
    if 'phone' in df.columns:
        df['phone'] = df['phone'].fillna('N/A')

    # Standardize dates
    if 'registration_date' in df.columns:
        df['registration_date'] = pd.to_datetime(df['registration_date'])

    # Add data quality flags
    df['is_email_valid'] = df['email'].str.contains('@', na=False)
    df['is_phone_valid'] = df['phone'].str.len() >= 10

    # Save cleaned data
    df.to_parquet(CLEANED_CUSTOMERS_FILE, index=False)

    print(f"Cleaned data saved to {CLEANED_CUSTOMERS_FILE}")
    print(f"Final record count: {len(df)}")

    return str(CLEANED_CUSTOMERS_FILE)


def calculate_quality_score(**context):
    """Compute completeness, validity, and consistency scores for the cleaned data."""
    # Read the cleaned data
    df = pd.read_parquet(CLEANED_CUSTOMERS_FILE)

    total_records = len(df)
    total_fields = len(df.columns)

    # Completeness Score: percentage of non-null values
    completeness_per_field = (1 - df.isnull().sum() / total_records).to_dict()
    overall_completeness = 1 - (df.isnull().sum().sum() / (total_records * total_fields))

    # Validity Score: percentage of valid values based on business rules
    validity_scores = {}

    # Email validity
    if 'is_email_valid' in df.columns:
        validity_scores['email'] = df['is_email_valid'].mean()
    else:
        validity_scores['email'] = df['email'].str.contains('@', na=False).mean()

    # Phone validity
    if 'is_phone_valid' in df.columns:
        validity_scores['phone'] = df['is_phone_valid'].mean()
    else:
        validity_scores['phone'] = 1.0

    # Age validity (reasonable range)
    if 'age' in df.columns:
        validity_scores['age'] = ((df['age'] >= 18) & (df['age'] <= 120)).mean()

    overall_validity = sum(validity_scores.values()) / len(validity_scores)

    # Consistency Score: check for data consistency
    consistency_scores = {}

    # State format consistency
    if 'state' in df.columns:
        consistency_scores['state_format'] = (df['state'].str.isupper() | (df['state'] == 'Unknown')).mean()

    # Country consistency
    if 'country' in df.columns:
        consistency_scores['country_format'] = (df['country'] == 'USA').mean()

    overall_consistency = (
        sum(consistency_scores.values()) / len(consistency_scores)
        if consistency_scores else 1.0
    )

    # Overall DQ Score
    overall_score = (overall_completeness + overall_validity + overall_consistency) / 3

    dq_scores = {
        'completeness': {
            'overall': round(overall_completeness, 4),
            'per_field': {k: round(v, 4) for k, v in completeness_per_field.items()}
        },
        'validity': {
            'overall': round(overall_validity, 4),
            'per_field': {k: round(v, 4) for k, v in validity_scores.items()}
        },
        'consistency': {
            'overall': round(overall_consistency, 4),
            'per_field': {k: round(v, 4) for k, v in consistency_scores.items()}
        },
        'overall_score': round(overall_score, 4),
        'total_records': total_records,
        'total_fields': total_fields,
        'timestamp': (
            context['execution_date'].isoformat()
            if context.get('execution_date') else datetime.now().isoformat()
        )
    }

    # Push scores to XCom for downstream tasks
    context['ti'].xcom_push(key='dq_scores', value=dq_scores)

    print("Data Quality Scores:")
    print(f"  Completeness: {dq_scores['completeness']['overall']:.2%}")
    print(f"  Validity: {dq_scores['validity']['overall']:.2%}")
    print(f"  Consistency: {dq_scores['consistency']['overall']:.2%}")
    print(f"  Overall: {dq_scores['overall_score']:.2%}")

    return dq_scores


def feature_engineering(**context):
    """Derive additional customer features from the cleaned data."""
    # Read the cleaned data
    df = pd.read_parquet(CLEANED_CUSTOMERS_FILE)

    # Feature: Customer tenure (days since registration)
    if 'registration_date' in df.columns:
        df['customer_tenure_days'] = (pd.Timestamp.now() - df['registration_date']).dt.days

    # Feature: Age group
    if 'age' in df.columns:
        df['age_group'] = pd.cut(
            df['age'],
            bins=[0, 25, 35, 45, 55, 65, 100],
            labels=['18-25', '26-35', '36-45', '46-55', '56-65', '65+']
        )

    # Feature: Income bracket
    if 'annual_income' in df.columns:
        df['income_bracket'] = pd.cut(
            df['annual_income'],
            bins=[0, 40000, 80000, 120000, 200000],
            labels=['Low', 'Medium', 'High', 'Premium']
        )

    # Feature: Loyalty tier
    if 'loyalty_points' in df.columns:
        df['loyalty_tier'] = pd.cut(
            df['loyalty_points'],
            bins=[-1, 1000, 3000, 6000, 10000],
            labels=['Bronze', 'Silver', 'Gold', 'Platinum']
        )

    # Feature: Customer value score (composite metric)
    if 'annual_income' in df.columns and 'loyalty_points' in df.columns:
        income_norm = (df['annual_income'] - df['annual_income'].min()) / (
            df['annual_income'].max() - df['annual_income'].min()
        )
        loyalty_norm = (df['loyalty_points'] - df['loyalty_points'].min()) / (
            df['loyalty_points'].max() - df['loyalty_points'].min()
        )
        df['customer_value_score'] = (income_norm * 0.6 + loyalty_norm * 0.4) * 100

    # Feature: Full name
    if 'first_name' in df.columns and 'last_name' in df.columns:
        df['full_name'] = df['first_name'] + ' ' + df['last_name']

    # Feature: Region (combined city and state)
    if 'city' in df.columns and 'state' in df.columns:
        df['region'] = df['city'] + ', ' + df['state']

    # Save the feature-enriched data
    df.to_parquet(FINAL_CUSTOMERS_FILE, index=False)

    print(f"Feature engineering complete. Added {len(df.columns)} total columns.")
    print("New features: customer_tenure_days, age_group, income_bracket, "
          "loyalty_tier, customer_value_score, full_name, region")
    print(f"Saved to {FINAL_CUSTOMERS_FILE}")

    return str(FINAL_CUSTOMERS_FILE)


def save_and_report(**context):
    """Save final outputs and produce a data-quality report."""
    # Get DQ scores from XCom
    ti = context['ti']
    dq_scores = ti.xcom_pull(task_ids='calculate_quality_score', key='dq_scores')

    # Read the final customers data
    df = pd.read_parquet(FINAL_CUSTOMERS_FILE)

    # Generate timestamp for file names
    timestamp = datetime.now().strftime('%Y%m%d_%H%M%S')

    # Save CSV export
    csv_file = PROCESSING_DIR / f"cleaned_customers_{timestamp}.csv"
    df.to_csv(csv_file, index=False)
    print(f"CSV export saved to {csv_file}")

    # Generate DQ Report
    report = {
        'report_metadata': {
            'generated_at': datetime.now().isoformat(),
            'execution_date': (
                context.get('execution_date').isoformat()
                if context.get('execution_date') else None
            ),
            'dag_run_id': context.get('dag_run').run_id if context.get('dag_run') else None,
        },
        'data_quality_scores': dq_scores,
        'data_summary': {
            'total_records': len(df),
            'total_columns': len(df.columns),
            'columns': list(df.columns),
            'record_count_by_city': (
                df['city'].value_counts().to_dict() if 'city' in df.columns else {}
            ),
            'record_count_by_state': (
                df['state'].value_counts().to_dict() if 'state' in df.columns else {}
            ),
        },
        'feature_engineering': {
            'new_features': [
                'customer_tenure_days', 'age_group', 'income_bracket',
                'loyalty_tier', 'customer_value_score', 'full_name', 'region'
            ],
            'feature_statistics': {
                'customer_value_score': {
                    'mean': (
                        float(df['customer_value_score'].mean())
                        if 'customer_value_score' in df.columns else None
                    ),
                    'std': (
                        float(df['customer_value_score'].std())
                        if 'customer_value_score' in df.columns else None
                    ),
                    'min': (
                        float(df['customer_value_score'].min())
                        if 'customer_value_score' in df.columns else None
                    ),
                    'max': (
                        float(df['customer_value_score'].max())
                        if 'customer_value_score' in df.columns else None
                    ),
                }
            }
        }
    }

    # Save DQ report
    report_file = PROCESSING_DIR / f"dq_report_{timestamp}.json"
    with open(report_file, 'w') as f:
        json.dump(report, f, indent=2, default=str)

    print(f"DQ Report saved to {report_file}")
    print("\n=== Pipeline Summary ===")
    print(f"Total records processed: {len(df)}")
    print(f"Overall DQ Score: {dq_scores['overall_score']:.2%}")
    print(f"CSV file: {csv_file}")
    print(f"Report file: {report_file}")

    return {
        'csv_file': str(csv_file),
        'report_file': str(report_file),
        'total_records': len(df),
        'overall_dq_score': dq_scores['overall_score']
    }


# Define the DAG
with DAG(
    dag_id='customer_data_quality_scoring_dag',
    default_args=default_args,
    description=(
        'Generate synthetic customer data, clean it, compute data-quality scores, '
        'engineer features, and save final outputs plus a quality report.'
    ),
    schedule_interval=None,
    start_date=days_ago(1),
    catchup=False,
    tags=['data_quality', 'customer', 'batch'],
) as dag:

    # Task 1: Generate synthetic data
    generate_synthetic_data_task = PythonOperator(
        task_id='generate_synthetic_data',
        python_callable=generate_synthetic_data,
    )

    # Task 2: Explore raw data (side branch)
    explore_raw_data_task = PythonOperator(
        task_id='explore_raw_data',
        python_callable=explore_raw_data,
    )

    # Task 3: Clean data
    clean_data_task = PythonOperator(
        task_id='clean_data',
        python_callable=clean_data,
    )

    # Task 4: Calculate quality score
    calculate_quality_score_task = PythonOperator(
        task_id='calculate_quality_score',
        python_callable=calculate_quality_score,
    )

    # Task 5: Feature engineering
    feature_engineering_task = PythonOperator(
        task_id='feature_engineering',
        python_callable=feature_engineering,
    )

    # Task 6: Save and report
    save_and_report_task = PythonOperator(
        task_id='save_and_report',
        python_callable=save_and_report,
    )

    # Define dependencies
    # Entry point: generate_synthetic_data
    # Fan-out to explore_raw_data (side branch) and clean_data
    generate_synthetic_data_task >> explore_raw_data_task
    generate_synthetic_data_task >> clean_data_task

    # Fan-out from clean_data to calculate_quality_score and feature_engineering
    clean_data_task >> calculate_quality_score_task
    clean_data_task >> feature_engineering_task

    # Fan-in: both calculate_quality_score and feature_engineering converge to save_and_report
    [calculate_quality_score_task, feature_engineering_task] >> save_and_report_task