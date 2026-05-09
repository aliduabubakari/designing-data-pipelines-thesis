import pandas as pd
import numpy as np
import json
import os
from datetime import datetime
from pathlib import Path
from typing import Dict, Any
from prefect import flow, task
from prefect.tasks import task_input_hash
from prefect.futures import PrefectFuture
import asyncio

# Constants
PROCESSING_DIR = Path("/tmp/airflow_dq_processing")
PROCESSING_DIR.mkdir(parents=True, exist_ok=True)

@task(retries=1, retry_delay_seconds=300, cache_key_fn=task_input_hash)
def generate_synthetic_data(num_rows: int = 3500) -> str:
    """Generate synthetic customer records."""
    print(f"Generating {num_rows} synthetic customer records...")
    
    # Create synthetic data
    np.random.seed(42)
    data = {
        'customer_id': range(1, num_rows + 1),
        'name': [f'Customer_{i}' for i in range(1, num_rows + 1)],
        'email': [f'customer_{i}@example.com' for i in range(1, num_rows + 1)],
        'age': np.random.randint(18, 80, num_rows),
        'income': np.random.normal(50000, 15000, num_rows).astype(int),
        'signup_date': pd.date_range('2020-01-01', periods=num_rows, freq='D').tolist(),
        'city': np.random.choice(['New York', 'Los Angeles', 'Chicago', 'Houston', 'Phoenix'], num_rows),
        'country': 'USA',
        'phone': [f'+1-555-{np.random.randint(1000, 9999):04d}' for _ in range(num_rows)],
        'status': np.random.choice(['active', 'inactive', 'pending'], num_rows, p=[0.7, 0.2, 0.1])
    }
    
    # Introduce some missing values for realism
    for i in range(num_rows // 20):  # 5% missing values
        col = np.random.choice(['email', 'phone', 'income'])
        row = np.random.randint(0, num_rows)
        data[col][row] = None
    
    df = pd.DataFrame(data)
    
    # Save to parquet
    output_path = PROCESSING_DIR / "raw_customers.parquet"
    df.to_parquet(output_path)
    print(f"Saved raw data to {output_path}")
    
    return str(output_path)

@task(retries=1, retry_delay_seconds=300)
def explore_raw_data(raw_data_path: str) -> Dict[str, Any]:
    """Perform exploratory analysis on the raw customer data."""
    print("Exploring raw customer data...")
    
    df = pd.read_parquet(raw_data_path)
    
    # Basic exploration
    exploration_results = {
        'total_records': len(df),
        'columns': list(df.columns),
        'dtypes': {col: str(dtype) for col, dtype in df.dtypes.items()},
        'missing_values': df.isnull().sum().to_dict(),
        'numeric_stats': {
            'age': {'min': df['age'].min(), 'max': df['age'].max(), 'mean': df['age'].mean()},
            'income': {'min': df['income'].min(), 'max': df['income'].max(), 'mean': df['income'].mean()}
        },
        'categorical_counts': {
            'city': df['city'].value_counts().to_dict(),
            'status': df['status'].value_counts().to_dict()
        }
    }
    
    print(f"Exploration complete: {exploration_results['total_records']} records found")
    print(f"Missing values: {exploration_results['missing_values']}")
    
    return exploration_results

@task(retries=1, retry_delay_seconds=300, cache_key_fn=task_input_hash)
def clean_data(raw_data_path: str) -> str:
    """Clean and standardize the raw customer dataset."""
    print("Cleaning customer data...")
    
    df = pd.read_parquet(raw_data_path)
    
    # Clean email addresses
    df['email'] = df['email'].str.lower()
    
    # Clean phone numbers
    df['phone'] = df['phone'].str.replace(' ', '')
    
    # Fill missing numeric values with median
    numeric_cols = df.select_dtypes(include=[np.number]).columns
    for col in numeric_cols:
        if df[col].isnull().any():
            df[col] = df[col].fillna(df[col].median())
    
    # Fill missing categorical values with mode
    categorical_cols = df.select_dtypes(include=['object']).columns
    for col in categorical_cols:
        if df[col].isnull().any():
            df[col] = df[col].fillna(df[col].mode()[0] if not df[col].mode().empty else 'Unknown')
    
    # Remove duplicates
    df = df.drop_duplicates(subset=['customer_id'])
    
    # Standardize city names
    df['city'] = df['city'].str.title()
    
    # Save cleaned data
    output_path = PROCESSING_DIR / "cleaned_customers.parquet"
    df.to_parquet(output_path)
    print(f"Saved cleaned data to {output_path}")
    
    return str(output_path)

@task(retries=1, retry_delay_seconds=300)
def calculate_quality_score(cleaned_data_path: str) -> Dict[str, float]:
    """Compute completeness, validity, and consistency scores for the cleaned data."""
    print("Calculating data quality scores...")
    
    df = pd.read_parquet(cleaned_data_path)
    
    # Calculate completeness score (percentage of non-null values)
    total_cells = df.size
    non_null_cells = df.notnull().sum().sum()
    completeness_score = (non_null_cells / total_cells) * 100
    
    # Calculate validity score (based on data validation rules)
    valid_emails = df['email'].str.contains(r'^[a-zA-Z0-9._%+-]+@[a-zA-Z0-9.-]+\.[a-zA-Z]{2,}$').sum()
    valid_phones = df['phone'].str.contains(r'^\+\d+-\d+-\d+$').sum()
    valid_ages = ((df['age'] >= 18) & (df['age'] <= 120)).sum()
    
    validity_score = ((valid_emails + valid_phones + valid_ages) / (len(df) * 3)) * 100
    
    # Calculate consistency score (based on data consistency rules)
    # Check if all customers from USA have US phone format
    us_customers = df[df['country'] == 'USA']
    if len(us_customers) > 0:
        us_phone_valid = us_customers['phone'].str.startswith('+1-').sum()
        phone_consistency = us_phone_valid / len(us_customers) * 100
    else:
        phone_consistency = 100
    
    # Check age-income consistency (rough heuristic)
    reasonable_income = ((df['age'] < 25) & (df['income'] < 100000)) | \
                       ((df['age'] >= 25) & (df['income'] >= 20000))
    income_consistency = reasonable_income.sum() / len(df) * 100
    
    consistency_score = (phone_consistency + income_consistency) / 2
    
    dq_scores = {
        'completeness': round(completeness_score, 2),
        'validity': round(validity_score, 2),
        'consistency': round(consistency_score, 2),
        'overall': round((completeness_score + validity_score + consistency_score) / 3, 2)
    }
    
    print(f"Data quality scores calculated: {dq_scores}")
    return dq_scores

@task(retries=1, retry_delay_seconds=300)
def feature_engineering(cleaned_data_path: str) -> str:
    """Derive additional customer features from the cleaned data."""
    print("Performing feature engineering...")
    
    df = pd.read_parquet(cleaned_data_path)
    
    # Create new features
    df['age_group'] = pd.cut(df['age'], 
                            bins=[0, 25, 35, 45, 55, 65, 100],
                            labels=['18-25', '26-35', '36-45', '46-55', '56-65', '66+'])
    
    df['income_category'] = pd.cut(df['income'],
                                  bins=[0, 30000, 60000, 90000, 120000, float('inf')],
                                  labels=['Very Low', 'Low', 'Medium', 'High', 'Very High'])
    
    df['customer_seniority'] = (pd.Timestamp.now() - pd.to_datetime(df['signup_date'])).dt.days
    
    df['lifetime_value'] = df['income'] * (df['customer_seniority'] / 365) * 0.1
    
    df['is_premium'] = (df['income'] > 75000) & (df['customer_seniority'] > 365)
    
    # Save final data with engineered features
    output_path = PROCESSING_DIR / "final_customers.parquet"
    df.to_parquet(output_path)
    print(f"Saved feature-engineered data to {output_path}")
    
    return str(output_path)

@task(retries=1, retry_delay_seconds=300)
def save_and_report(dq_scores: Dict[str, float], final_data_path: str) -> Dict[str, str]:
    """Save final outputs and produce a data-quality report."""
    print("Saving final outputs and generating report...")
    
    # Read final data
    df = pd.read_parquet(final_data_path)
    
    # Generate timestamp for file names
    timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
    
    # Save cleaned data as CSV
    csv_path = PROCESSING_DIR / f"cleaned_customers_{timestamp}.csv"
    df.to_csv(csv_path, index=False)
    print(f"Saved CSV export to {csv_path}")
    
    # Create comprehensive quality report
    report = {
        'timestamp': timestamp,
        'data_quality_scores': dq_scores,
        'dataset_summary': {
            'total_records': len(df),
            'total_columns': len(df.columns),
            'memory_usage_mb': df.memory_usage(deep=True).sum() / 1024 / 1024
        },
        'feature_summary': {
            'numeric_features': df.select_dtypes(include=[np.number]).columns.tolist(),
            'categorical_features': df.select_dtypes(include=['object', 'category']).columns.tolist(),
            'date_features': df.select_dtypes(include=['datetime']).columns.tolist()
        },
        'quality_assessment': {
            'status': 'PASS' if dq_scores['overall'] >= 80 else 'WARNING' if dq_scores['overall'] >= 60 else 'FAIL',
            'recommendations': []
        }
    }
    
    # Add recommendations based on scores
    if dq_scores['completeness'] < 95:
        report['quality_assessment']['recommendations'].append(
            "Improve data collection processes to reduce missing values"
        )
    
    if dq_scores['validity'] < 90:
        report['quality_assessment']['recommendations'].append(
            "Implement data validation rules at point of entry"
        )
    
    if dq_scores['consistency'] < 85:
        report['quality_assessment']['recommendations'].append(
            "Review business rules for data consistency"
        )
    
    # Save report as JSON
    report_path = PROCESSING_DIR / f"dq_report_{timestamp}.json"
    with open(report_path, 'w') as f:
        json.dump(report, f, indent=2, default=str)
    
    print(f"Generated quality report at {report_path}")
    print(f"Overall quality score: {dq_scores['overall']}%")
    
    return {
        'csv_export_path': str(csv_path),
        'quality_report_path': str(report_path),
        'final_data_path': final_data_path
    }

@flow(name="customer_dq_scoring_pipeline")
def customer_dq_scoring_pipeline(num_rows: int = 3500):
    """Customer Data Quality Scoring Pipeline."""
    print("Starting Customer Data Quality Scoring Pipeline...")
    
    # Generate synthetic data
    raw_data_path = generate_synthetic_data(num_rows)
    
    # Run exploration and cleaning in parallel
    exploration_future = explore_raw_data.submit(raw_data_path)
    cleaned_data_path = clean_data(raw_data_path)
    
    # Wait for exploration to complete (though it doesn't produce output needed downstream)
    exploration_results = exploration_future.result()
    print(f"Exploration completed: {exploration_results['total_records']} records analyzed")
    
    # Run quality scoring and feature engineering in parallel
    quality_scores_future = calculate_quality_score.submit(cleaned_data_path)
    final_data_path_future = feature_engineering.submit(cleaned_data_path)
    
    # Gather results from parallel tasks
    dq_scores = quality_scores_future.result()
    final_data_path = final_data_path_future.result()
    
    # Save final outputs and generate report
    outputs = save_and_report(dq_scores, final_data_path)
    
    print("Customer Data Quality Scoring Pipeline completed successfully!")
    print(f"Outputs generated:")
    print(f"  - CSV Export: {outputs['csv_export_path']}")
    print(f"  - Quality Report: {outputs['quality_report_path']}")
    print(f"  - Final Data: {outputs['final_data_path']}")
    
    return outputs

if __name__ == "__main__":
    # Schedule deployment could be configured here if needed
    # Example: @flow(schedule=CronSchedule(cron="0 0 * * *"))
    customer_dq_scoring_pipeline()