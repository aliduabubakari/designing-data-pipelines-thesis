import pandas as pd
import numpy as np
import json
import os
import tempfile
from datetime import datetime
from pathlib import Path
from typing import Dict, Any
from prefect import flow, task
from prefect.tasks import task_input_hash
from prefect.futures import PrefectFuture
from prefect.task_runners import ConcurrentTaskRunner


@task(retries=1, retry_delay_seconds=300, cache_key_fn=task_input_hash)
def generate_synthetic_data(num_rows: int = 3500) -> str:
    """Generate synthetic customer records."""
    output_path = "/tmp/airflow_dq_processing/raw_customers.parquet"
    os.makedirs(os.path.dirname(output_path), exist_ok=True)
    
    np.random.seed(42)
    n = num_rows
    
    data = {
        'customer_id': np.arange(1, n + 1),
        'name': [f'Customer_{i}' for i in range(1, n + 1)],
        'email': [f'customer_{i}@example.com' for i in range(1, n + 1)],
        'age': np.random.randint(18, 80, n),
        'income': np.random.normal(50000, 15000, n).astype(int),
        'signup_date': pd.date_range('2020-01-01', periods=n, freq='D').strftime('%Y-%m-%d'),
        'last_purchase': pd.date_range('2023-01-01', periods=n, freq='D').strftime('%Y-%m-%d'),
        'country': np.random.choice(['US', 'UK', 'CA', 'AU', 'DE'], n),
        'status': np.random.choice(['active', 'inactive', 'pending'], n, p=[0.7, 0.2, 0.1]),
        'credit_score': np.random.randint(300, 850, n)
    }
    
    df = pd.DataFrame(data)
    df.to_parquet(output_path)
    return output_path


@task(retries=1, retry_delay_seconds=300)
def explore_raw_data(raw_data_path: str) -> None:
    """Perform exploratory analysis on the raw customer data."""
    df = pd.read_parquet(raw_data_path)
    
    print(f"Raw data shape: {df.shape}")
    print(f"Columns: {list(df.columns)}")
    print("\nData types:")
    print(df.dtypes)
    print("\nMissing values:")
    print(df.isnull().sum())
    print("\nBasic statistics:")
    print(df.describe())
    
    return None


@task(retries=1, retry_delay_seconds=300, cache_key_fn=task_input_hash)
def clean_data(raw_data_path: str) -> str:
    """Clean and standardize the raw customer dataset."""
    output_path = "/tmp/airflow_dq_processing/cleaned_customers.parquet"
    os.makedirs(os.path.dirname(output_path), exist_ok=True)
    
    df = pd.read_parquet(raw_data_path)
    
    df_clean = df.copy()
    
    df_clean['email'] = df_clean['email'].str.lower()
    
    df_clean['country'] = df_clean['country'].str.upper()
    
    age_mask = (df_clean['age'] >= 18) & (df_clean['age'] <= 100)
    df_clean.loc[~age_mask, 'age'] = np.nan
    
    income_mask = (df_clean['income'] >= 0) & (df_clean['income'] <= 1000000)
    df_clean.loc[~income_mask, 'income'] = np.nan
    
    credit_mask = (df_clean['credit_score'] >= 300) & (df_clean['credit_score'] <= 850)
    df_clean.loc[~credit_mask, 'credit_score'] = np.nan
    
    df_clean['signup_date'] = pd.to_datetime(df_clean['signup_date'], errors='coerce')
    df_clean['last_purchase'] = pd.to_datetime(df_clean['last_purchase'], errors='coerce')
    
    df_clean.to_parquet(output_path)
    return output_path


@task(retries=1, retry_delay_seconds=300)
def calculate_quality_score(cleaned_data_path: str) -> Dict[str, float]:
    """Compute completeness, validity, and consistency scores for the cleaned data."""
    df = pd.read_parquet(cleaned_data_path)
    
    total_rows = len(df)
    total_cells = total_rows * len(df.columns)
    
    completeness = 1 - (df.isnull().sum().sum() / total_cells)
    
    valid_age = ((df['age'] >= 18) & (df['age'] <= 100)).sum() / total_rows
    valid_income = ((df['income'] >= 0) & (df['income'] <= 1000000)).sum() / total_rows
    valid_credit = ((df['credit_score'] >= 300) & (df['credit_score'] <= 850)).sum() / total_rows
    validity = (valid_age + valid_income + valid_credit) / 3
    
    email_consistency = (df['email'].str.contains('@', na=False)).sum() / total_rows
    country_consistency = (df['country'].isin(['US', 'UK', 'CA', 'AU', 'DE'])).sum() / total_rows
    status_consistency = (df['status'].isin(['active', 'inactive', 'pending'])).sum() / total_rows
    consistency = (email_consistency + country_consistency + status_consistency) / 3
    
    overall_score = (completeness + validity + consistency) / 3
    
    scores = {
        'completeness': round(completeness, 4),
        'validity': round(validity, 4),
        'consistency': round(consistency, 4),
        'overall_score': round(overall_score, 4),
        'total_rows': total_rows,
        'total_columns': len(df.columns)
    }
    
    return scores


@task(retries=1, retry_delay_seconds=300)
def feature_engineering(cleaned_data_path: str) -> str:
    """Derive additional customer features from the cleaned data."""
    output_path = "/tmp/airflow_dq_processing/final_customers.parquet"
    os.makedirs(os.path.dirname(output_path), exist_ok=True)
    
    df = pd.read_parquet(cleaned_data_path)
    
    df_final = df.copy()
    
    if 'signup_date' in df_final.columns and 'last_purchase' in df_final.columns:
        df_final['signup_date'] = pd.to_datetime(df_final['signup_date'])
        df_final['last_purchase'] = pd.to_datetime(df_final['last_purchase'])
        df_final['customer_tenure_days'] = (datetime.now() - df_final['signup_date']).dt.days
        df_final['days_since_last_purchase'] = (datetime.now() - df_final['last_purchase']).dt.days
    
    if 'age' in df_final.columns and 'income' in df_final.columns:
        df_final['age_group'] = pd.cut(df_final['age'], 
                                      bins=[0, 25, 35, 45, 55, 65, 100], 
                                      labels=['18-25', '26-35', '36-45', '46-55', '56-65', '65+'])
        df_final['income_category'] = pd.cut(df_final['income'], 
                                           bins=[0, 30000, 60000, 90000, float('inf')], 
                                           labels=['Low', 'Medium', 'High', 'Very High'])
    
    if 'credit_score' in df_final.columns:
        df_final['credit_tier'] = pd.cut(df_final['credit_score'], 
                                        bins=[300, 580, 670, 740, 800, 850], 
                                        labels=['Poor', 'Fair', 'Good', 'Very Good', 'Excellent'])
    
    df_final['loyalty_score'] = np.random.uniform(0, 1, len(df_final))
    
    df_final.to_parquet(output_path)
    return output_path


@task(retries=1, retry_delay_seconds=300)
def save_and_report(dq_scores: Dict[str, float], final_data_path: str) -> Dict[str, str]:
    """Save final outputs and produce a data-quality report."""
    timestamp = datetime.now().strftime('%Y%m%d_%H%M%S')
    
    cleaned_df = pd.read_parquet(final_data_path.replace('final_customers', 'cleaned_customers'))
    csv_path = f"/tmp/airflow_dq_processing/cleaned_customers_{timestamp}.csv"
    cleaned_df.to_csv(csv_path, index=False)
    
    report_data = {
        'generated_at': datetime.now().isoformat(),
        'data_quality_scores': dq_scores,
        'output_files': {
            'raw_data': '/tmp/airflow_dq_processing/raw_customers.parquet',
            'cleaned_data': '/tmp/airflow_dq_processing/cleaned_customers.parquet',
            'final_data': final_data_path,
            'cleaned_csv': csv_path
        },
        'summary': {
            'total_customers': dq_scores.get('total_rows', 0),
            'overall_quality_score': dq_scores.get('overall_score', 0),
            'status': 'SUCCESS'
        }
    }
    
    report_path = f"/tmp/airflow_dq_processing/dq_report_{timestamp}.json"
    with open(report_path, 'w') as f:
        json.dump(report_data, f, indent=2)
    
    print(f"Data Quality Report saved to: {report_path}")
    print(f"CSV export saved to: {csv_path}")
    print(f"Overall Quality Score: {dq_scores.get('overall_score', 0):.2%}")
    
    return {
        'csv_path': csv_path,
        'report_path': report_path,
        'final_data_path': final_data_path
    }


@flow(name="customer_dq_scoring_pipeline", task_runner=ConcurrentTaskRunner())
def customer_dq_scoring_pipeline(num_rows: int = 3500):
    """Customer Data Quality Scoring Pipeline."""
    print("Starting Customer Data Quality Scoring Pipeline")
    
    raw_data_path = generate_synthetic_data(num_rows)
    
    explore_future = explore_raw_data.submit(raw_data_path)
    
    cleaned_data_path = clean_data.submit(raw_data_path)
    
    cleaned_data_result = cleaned_data_path.result()
    
    quality_future = calculate_quality_score.submit(cleaned_data_result)
    features_future = feature_engineering.submit(cleaned_data_result)
    
    quality_scores = quality_future.result()
    final_data_path = features_future.result()
    
    outputs = save_and_report(quality_scores, final_data_path)
    
    print("Pipeline completed successfully")
    return outputs


if __name__ == "__main__":
    # Schedule deployment could be added here if needed
    # Example: @flow(schedule=CronSchedule(cron="0 0 * * *"))
    customer_dq_scoring_pipeline()