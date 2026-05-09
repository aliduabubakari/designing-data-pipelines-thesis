from prefect import flow, task
from prefect.tasks import task_input_hash
from datetime import timedelta
import pandas as pd
import numpy as np
import json
import os
from pathlib import Path
from datetime import datetime

@task(retries=1, retry_delay=timedelta(minutes=5), cache_key_fn=task_input_hash)
def generate_synthetic_data(num_rows: int = 3500) -> str:
    """Generate synthetic customer data and save as parquet."""
    output_path = "/tmp/airflow_dq_processing/raw_customers.parquet"
    Path("/tmp/airflow_dq_processing").mkdir(parents=True, exist_ok=True)
    
    # Generate synthetic data
    np.random.seed(42)
    data = {
        'customer_id': range(1, num_rows + 1),
        'name': [f'Customer_{i}' for i in range(1, num_rows + 1)],
        'email': [f'customer_{i}@example.com' for i in range(1, num_rows + 1)],
        'age': np.random.randint(18, 80, num_rows),
        'income': np.random.normal(50000, 15000, num_rows).astype(int),
        'signup_date': pd.date_range('2020-01-01', periods=num_rows, freq='D').tolist(),
        'region': np.random.choice(['North', 'South', 'East', 'West'], num_rows)
    }
    
    df = pd.DataFrame(data)
    df.to_parquet(output_path)
    return output_path

@task(retries=1, retry_delay=timedelta(minutes=5))
def explore_raw_data(raw_data_path: str):
    """Perform exploratory analysis on raw customer data."""
    df = pd.read_parquet(raw_data_path)
    
    # Basic exploratory analysis
    print(f"Raw data shape: {df.shape}")
    print(f"Columns: {df.columns.tolist()}")
    print(f"Data types:\n{df.dtypes}")
    print(f"Missing values:\n{df.isnull().sum()}")
    print(f"Basic statistics:\n{df.describe()}")

@task(retries=1, retry_delay=timedelta(minutes=5), cache_key_fn=task_input_hash)
def clean_data(raw_data_path: str) -> str:
    """Clean and standardize raw customer data."""
    output_path = "/tmp/airflow_dq_processing/cleaned_customers.parquet"
    df = pd.read_parquet(raw_data_path)
    
    # Basic cleaning operations
    df = df.dropna()
    df['email'] = df['email'].str.lower()
    df['region'] = df['region'].str.upper()
    df['age'] = df['age'].clip(18, 100)
    df['income'] = df['income'].clip(0, None)
    
    df.to_parquet(output_path)
    return output_path

@task(retries=1, retry_delay=timedelta(minutes=5))
def calculate_quality_score(cleaned_data_path: str) -> dict:
    """Compute data quality scores for cleaned data."""
    df = pd.read_parquet(cleaned_data_path)
    
    # Calculate quality scores
    completeness_score = 1.0 - (df.isnull().sum().sum() / (df.shape[0] * df.shape[1]))
    
    # Validity checks (example checks)
    valid_emails = df['email'].str.contains('@').mean()
    valid_ages = ((df['age'] >= 18) & (df['age'] <= 100)).mean()
    validity_score = (valid_emails + valid_ages) / 2
    
    # Consistency checks (example checks)
    consistent_region = (df['region'].isin(['NORTH', 'SOUTH', 'EAST', 'WEST'])).mean()
    consistent_income = (df['income'] >= 0).mean()
    consistency_score = (consistent_region + consistent_income) / 2
    
    dq_scores = {
        'completeness': completeness_score,
        'validity': validity_score,
        'consistency': consistency_score,
        'overall_score': (completeness_score + validity_score + consistency_score) / 3,
        'timestamp': datetime.now().isoformat(),
        'record_count': len(df)
    }
    
    return dq_scores

@task(retries=1, retry_delay=timedelta(minutes=5), cache_key_fn=task_input_hash)
def feature_engineering(cleaned_data_path: str) -> str:
    """Derive additional customer features."""
    output_path = "/tmp/airflow_dq_processing/final_customers.parquet"
    df = pd.read_parquet(cleaned_data_path)
    
    # Feature engineering examples
    df['income_bucket'] = pd.cut(df['income'], bins=5, labels=['Low', 'Medium-Low', 'Medium', 'Medium-High', 'High'])
    df['age_group'] = pd.cut(df['age'], bins=[18, 30, 45, 60, 100], labels=['18-29', '30-44', '45-59', '60+'])
    df['customer_seniority'] = (datetime.now() - pd.to_datetime(df['signup_date'])).dt.days
    
    df.to_parquet(output_path)
    return output_path

@task(retries=1, retry_delay=timedelta(minutes=5))
def save_and_report(dq_scores: dict, final_data_path: str):
    """Save final outputs and produce data quality report."""
    timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
    
    # Save CSV export
    df_final = pd.read_parquet(final_data_path)
    csv_path = f"/tmp/airflow_dq_processing/cleaned_customers_{timestamp}.csv"
    df_final.to_csv(csv_path, index=False)
    
    # Save quality report
    report_path = f"/tmp/airflow_dq_processing/dq_report_{timestamp}.json"
    with open(report_path, 'w') as f:
        json.dump(dq_scores, f, indent=2)
    
    print(f"CSV export saved to: {csv_path}")
    print(f"Quality report saved to: {report_path}")
    print(f"Data quality scores: {json.dumps(dq_scores, indent=2)}")

@flow(name="customer_dq_scoring_pipeline")
def customer_dq_scoring_pipeline():
    """Main pipeline for customer data quality scoring."""
    # Generate synthetic data
    raw_data_path = generate_synthetic_data()
    
    # Explore raw data (side branch)
    explore_raw_data.submit(raw_data_path)
    
    # Clean data
    cleaned_data_path = clean_data(raw_data_path)
    
    # Parallel processing: quality scoring and feature engineering
    dq_scores_future = calculate_quality_score.submit(cleaned_data_path)
    final_data_path_future = feature_engineering.submit(cleaned_data_path)
    
    # Wait for both tasks to complete
    dq_scores = dq_scores_future.result()
    final_data_path = final_data_path_future.result()
    
    # Save results and generate report
    save_and_report(dq_scores, final_data_path)

if __name__ == "__main__":
    # Schedule deployment would be configured here if needed
    # Example: flow.serve(name="customer-dq-scoring", cron="0 2 * * *")
    customer_dq_scoring_pipeline()