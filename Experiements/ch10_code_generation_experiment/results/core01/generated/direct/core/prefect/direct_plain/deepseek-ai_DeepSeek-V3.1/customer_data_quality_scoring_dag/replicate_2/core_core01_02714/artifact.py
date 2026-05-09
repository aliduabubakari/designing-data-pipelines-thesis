from prefect import flow, task
from prefect.tasks import task_input_hash
from datetime import datetime, timedelta
import pandas as pd
import numpy as np
import json
import os
from pathlib import Path

# Create processing directory if it doesn't exist
PROCESSING_DIR = "/tmp/airflow_dq_processing"
os.makedirs(PROCESSING_DIR, exist_ok=True)

@task(retries=1, retry_delay=timedelta(minutes=5), cache_key_fn=task_input_hash)
def generate_synthetic_data(num_rows: int = 3500) -> str:
    """Generate synthetic customer records and save as parquet file."""
    np.random.seed(42)
    
    # Generate synthetic data
    data = {
        'customer_id': range(1, num_rows + 1),
        'name': [f'Customer_{i}' for i in range(1, num_rows + 1)],
        'email': [f'customer_{i}@example.com' for i in range(1, num_rows + 1)],
        'age': np.random.randint(18, 80, num_rows),
        'income': np.random.normal(50000, 15000, num_rows).astype(int),
        'signup_date': pd.date_range('2020-01-01', periods=num_rows, freq='D').tolist(),
        'region': np.random.choice(['North', 'South', 'East', 'West'], num_rows),
        'is_active': np.random.choice([True, False], num_rows, p=[0.7, 0.3])
    }
    
    df = pd.DataFrame(data)
    output_path = f"{PROCESSING_DIR}/raw_customers.parquet"
    df.to_parquet(output_path, index=False)
    return output_path

@task(retries=1, retry_delay=timedelta(minutes=5))
def explore_raw_data(raw_data_path: str):
    """Perform exploratory analysis on the raw customer data."""
    df = pd.read_parquet(raw_data_path)
    
    # Basic exploratory analysis
    print(f"Raw data shape: {df.shape}")
    print(f"Columns: {df.columns.tolist()}")
    print(f"Data types:\n{df.dtypes}")
    print(f"Missing values:\n{df.isnull().sum()}")
    print(f"Basic statistics:\n{df.describe()}")
    
    # Additional exploration could be added here
    return None

@task(retries=1, retry_delay=timedelta(minutes=5), cache_key_fn=task_input_hash)
def clean_data(raw_data_path: str) -> str:
    """Clean and standardize the raw customer dataset."""
    df = pd.read_parquet(raw_data_path)
    
    # Basic cleaning operations
    df = df.drop_duplicates()
    
    # Handle missing values (example)
    df = df.dropna(subset=['email', 'name'])
    
    # Standardize data types and formats
    df['email'] = df['email'].str.lower().str.strip()
    df['name'] = df['name'].str.title().str.strip()
    df['region'] = df['region'].str.title().str.strip()
    
    # Remove invalid data (example)
    df = df[df['age'] >= 18]
    df = df[df['income'] > 0]
    
    output_path = f"{PROCESSING_DIR}/cleaned_customers.parquet"
    df.to_parquet(output_path, index=False)
    return output_path

@task(retries=1, retry_delay=timedelta(minutes=5))
def calculate_quality_score(cleaned_data_path: str) -> dict:
    """Compute completeness, validity, and consistency scores for the cleaned data."""
    df = pd.read_parquet(cleaned_data_path)
    
    # Calculate completeness score
    completeness = 1 - (df.isnull().sum().sum() / (df.shape[0] * df.shape[1]))
    
    # Calculate validity score (example checks)
    valid_emails = df['email'].str.contains('@').sum() / len(df)
    valid_ages = ((df['age'] >= 18) & (df['age'] <= 100)).sum() / len(df)
    validity = (valid_emails + valid_ages) / 2
    
    # Calculate consistency score (example)
    consistent_regions = df['region'].isin(['North', 'South', 'East', 'West']).sum() / len(df)
    consistency = consistent_regions
    
    dq_scores = {
        'completeness': round(completeness, 4),
        'validity': round(validity, 4),
        'consistency': round(consistency, 4),
        'overall_score': round((completeness + validity + consistency) / 3, 4),
        'timestamp': datetime.now().isoformat(),
        'record_count': len(df)
    }
    
    return dq_scores

@task(retries=1, retry_delay=timedelta(minutes=5), cache_key_fn=task_input_hash)
def feature_engineering(cleaned_data_path: str) -> str:
    """Derive additional customer features from the cleaned data."""
    df = pd.read_parquet(cleaned_data_path)
    
    # Feature engineering examples
    df['age_group'] = pd.cut(df['age'], bins=[18, 30, 40, 50, 60, 100], 
                            labels=['18-29', '30-39', '40-49', '50-59', '60+'])
    
    df['income_category'] = pd.cut(df['income'], bins=[0, 30000, 60000, 90000, 120000, float('inf')],
                                  labels=['Low', 'Medium', 'High', 'Very High', 'Premium'])
    
    df['customer_tenure_days'] = (datetime.now() - pd.to_datetime(df['signup_date'])).dt.days
    
    output_path = f"{PROCESSING_DIR}/final_customers.parquet"
    df.to_parquet(output_path, index=False)
    return output_path

@task(retries=1, retry_delay=timedelta(minutes=5))
def save_and_report(dq_scores: dict, final_data_path: str):
    """Save final outputs and produce a data-quality report."""
    timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
    
    # Save CSV export
    final_df = pd.read_parquet(final_data_path)
    csv_path = f"{PROCESSING_DIR}/cleaned_customers_{timestamp}.csv"
    final_df.to_csv(csv_path, index=False)
    
    # Save quality report
    report_path = f"{PROCESSING_DIR}/dq_report_{timestamp}.json"
    with open(report_path, 'w') as f:
        json.dump(dq_scores, f, indent=2)
    
    print(f"CSV export saved to: {csv_path}")
    print(f"Quality report saved to: {report_path}")
    print(f"Data Quality Scores: {json.dumps(dq_scores, indent=2)}")
    
    return csv_path, report_path

@flow(name="customer_dq_scoring_pipeline")
def customer_data_quality_scoring_pipeline():
    """Main pipeline flow for customer data quality scoring."""
    # Generate synthetic data
    raw_data_path = generate_synthetic_data()
    
    # Exploratory analysis (side branch)
    explore_future = explore_raw_data.submit(raw_data_path)
    
    # Clean data
    cleaned_data_path = clean_data(raw_data_path)
    
    # Parallel processing: quality scoring and feature engineering
    dq_scores_future = calculate_quality_score.submit(cleaned_data_path)
    final_data_future = feature_engineering.submit(cleaned_data_path)
    
    # Wait for both parallel tasks to complete
    dq_scores = dq_scores_future.result()
    final_data_path = final_data_future.result()
    
    # Save results and generate report
    save_and_report(dq_scores, final_data_path)

if __name__ == "__main__":
    # Schedule deployment could be configured here if needed
    # Example: flow.schedule(cron="0 0 * * *") for daily execution
    customer_data_quality_scoring_pipeline()