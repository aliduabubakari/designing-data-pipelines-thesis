from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.utils.dates import days_ago
from datetime import datetime, timedelta
import os
import pandas as pd
import json
import random

# Default arguments for DAG
default_args = {
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
    'start_date': days_ago(1),
}

# Processing directory
PROCESSING_DIR = '/tmp/airflow_dq_processing'

def generate_synthetic_data(**context):
    """Generate synthetic customer records and save as parquet."""
    os.makedirs(PROCESSING_DIR, exist_ok=True)
    output_path = os.path.join(PROCESSING_DIR, 'raw_customers.parquet')
    
    # Generate synthetic data
    num_rows = 3500
    data = {
        'customer_id': range(1, num_rows + 1),
        'name': [f'Customer_{i}' for i in range(1, num_rows + 1)],
        'email': [f'customer{i}@example.com' if i % 10 != 0 else None for i in range(1, num_rows + 1)],
        'phone': [f'555-{random.randint(100, 999)}-{random.randint(1000, 9999)}' for _ in range(num_rows)],
        'address': [f'{random.randint(100, 999)} Main St' for _ in range(num_rows)],
        'city': random.choices(['New York', 'Los Angeles', 'Chicago', 'Houston', 'Phoenix'], k=num_rows),
        'state': random.choices(['NY', 'CA', 'IL', 'TX', 'AZ'], k=num_rows),
        'zip_code': [f'{random.randint(10000, 99999)}' for _ in range(num_rows)],
        'signup_date': [datetime(2023, random.randint(1, 12), random.randint(1, 28)).date() for _ in range(num_rows)],
        'age': [random.randint(18, 80) for _ in range(num_rows)],
    }
    
    df = pd.DataFrame(data)
    df.to_parquet(output_path, index=False)
    return output_path

def explore_raw_data(**context):
    """Perform exploratory analysis on raw customer data."""
    input_path = os.path.join(PROCESSING_DIR, 'raw_customers.parquet')
    df = pd.read_parquet(input_path)
    
    # Basic exploratory analysis
    print(f"Raw data shape: {df.shape}")
    print(f"Columns: {df.columns.tolist()}")
    print(f"Missing values:\n{df.isnull().sum()}")
    print(f"Data types:\n{df.dtypes}")
    print(f"Sample data:\n{df.head(3)}")

def clean_data(**context):
    """Clean and standardize the raw customer dataset."""
    input_path = os.path.join(PROCESSING_DIR, 'raw_customers.parquet')
    output_path = os.path.join(PROCESSING_DIR, 'cleaned_customers.parquet')
    
    df = pd.read_parquet(input_path)
    
    # Cleaning operations
    # Standardize email: lowercase, remove spaces
    df['email'] = df['email'].str.lower().str.strip() if df['email'].dtype == 'object' else df['email']
    
    # Standardize phone: remove non-numeric characters
    df['phone'] = df['phone'].astype(str).str.replace(r'[^0-9]', '', regex=True)
    
    # Fill missing emails with placeholder
    df['email'] = df['email'].fillna('unknown@example.com')
    
    # Standardize city/state: title case
    df['city'] = df['city'].str.title()
    df['state'] = df['state'].str.upper()
    
    # Ensure zip_code is string and pad with zeros if needed
    df['zip_code'] = df['zip_code'].astype(str).str.zfill(5)
    
    # Drop rows with missing critical fields (example)
    df = df.dropna(subset=['customer_id', 'name'])
    
    df.to_parquet(output_path, index=False)
    return output_path

def calculate_quality_score(**context):
    """Compute completeness, validity, and consistency scores for cleaned data."""
    input_path = os.path.join(PROCESSING_DIR, 'cleaned_customers.parquet')
    df = pd.read_parquet(input_path)
    
    total_records = len(df)
    total_fields = df.shape[0] * df.shape[1]
    
    # Completeness: ratio of non-null values
    non_null_count = df.count().sum()
    completeness_score = non_null_count / total_fields if total_fields > 0 else 0
    
    # Validity: check email format and phone format
    valid_email = df['email'].str.contains(r'^[^@]+@[^@]+\.[^@]+$', na=False).sum()
    valid_phone = df['phone'].str.match(r'^\d{10}$').sum()
    validity_score = (valid_email + valid_phone) / (2 * total_records) if total_records > 0 else 0
    
    # Consistency: check state codes are valid
    valid_states = {'NY', 'CA', 'IL', 'TX', 'AZ'}
    consistent_state = df['state'].isin(valid_states).sum()
    consistency_score = consistent_state / total_records if total_records > 0 else 0
    
    # Overall quality score (weighted average)
    overall_score = (completeness_score * 0.4 + validity_score * 0.3 + consistency_score * 0.3)
    
    scores = {
        'completeness': round(completeness_score, 4),
        'validity': round(validity_score, 4),
        'consistency': round(consistency_score, 4),
        'overall': round(overall_score, 4),
        'total_records': total_records,
        'valid_email_count': int(valid_email),
        'valid_phone_count': int(valid_phone),
        'consistent_state_count': int(consistent_state),
    }
    
    return scores

def feature_engineering(**context):
    """Derive additional customer features from cleaned data."""
    input_path = os.path.join(PROCESSING_DIR, 'cleaned_customers.parquet')
    output_path = os.path.join(PROCESSING_DIR, 'final_customers.parquet')
    
    df = pd.read_parquet(input_path)
    
    # Feature engineering
    # Extract email domain
    df['email_domain'] = df['email'].str.split('@').str[1]
    
    # Create age group
    bins = [0, 25, 35, 50, 100]
    labels = ['18-25', '26-35', '36-50', '51+']
    df['age_group'] = pd.cut(df['age'], bins=bins, labels=labels, right=False)
    
    # Create location feature
    df['location'] = df['city'] + ', ' + df['state']
    
    # Create tenure (days since signup)
    today = datetime.now().date()
    df['tenure_days'] = (today - df['signup_date']).dt.days
    
    # Create is_phone_valid flag
    df['is_phone_valid'] = df['phone'].str.match(r'^\d{10}$')
    
    df.to_parquet(output_path, index=False)
    return output_path

def save_and_report(**context):
    """Save final outputs and produce a data-quality report."""
    # Pull quality scores from XCom
    ti = context['ti']
    dq_scores = ti.xcom_pull(task_ids='calculate_quality_score')
    
    # Read final customers data
    final_customers_path = os.path.join(PROCESSING_DIR, 'final_customers.parquet')
    df_final = pd.read_parquet(final_customers_path)
    
    # Generate timestamp for filenames
    timestamp = datetime.now().strftime('%Y%m%d_%H%M%S')
    
    # Save cleaned data as CSV (with timestamp)
    csv_path = os.path.join(PROCESSING_DIR, f'cleaned_customers_{timestamp}.csv')
    df_final.to_csv(csv_path, index=False)
    
    # Create quality report
    report = {
        'generated_at': datetime.now().isoformat(),
        'data_quality_scores': dq_scores,
        'final_dataset': {
            'rows': len(df_final),
            'columns': df_final.columns.tolist(),
            'file_path': final_customers_path,
        },
        'outputs': {
            'csv_export': csv_path,
            'json_report': None,  # Will be set below
        }
    }
    
    # Save quality report as JSON
    json_path = os.path.join(PROCESSING_DIR, f'dq_report_{timestamp}.json')
    report['outputs']['json_report'] = json_path
    with open(json_path, 'w') as f:
        json.dump(report, f, indent=2)
    
    print(f"Report generated: {json_path}")
    print(f"CSV export: {csv_path}")
    return report

# Define DAG
with DAG(
    'customer_data_quality_scoring_dag',
    default_args=default_args,
    description='Customer Data Quality Scoring Pipeline',
    schedule_interval=None,
    catchup=False,
    tags=['data_quality', 'customer'],
) as dag:
    
    # Define tasks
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
    
    # Define dependencies
    t1 >> t2  # explore_raw_data depends on generate_synthetic_data
    t1 >> t3  # clean_data depends on generate_synthetic_data
    t3 >> t4  # calculate_quality_score depends on clean_data
    t3 >> t5  # feature_engineering depends on clean_data
    t4 >> t6  # save_and_report depends on calculate_quality_score
    t5 >> t6  # save_and_report depends on feature_engineering