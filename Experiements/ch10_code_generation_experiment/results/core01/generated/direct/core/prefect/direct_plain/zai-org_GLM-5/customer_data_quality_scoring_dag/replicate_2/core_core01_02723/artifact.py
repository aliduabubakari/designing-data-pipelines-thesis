"""
Customer Data Quality Scoring Pipeline
Pipeline ID: customer_data_quality_scoring_dag
"""

import json
from datetime import datetime
from pathlib import Path

import numpy as np
import pandas as pd
from prefect import flow, task

# Constants
PROCESSING_DIR = Path("/tmp/airflow_dq_processing")
RAW_CUSTOMERS_FILE = PROCESSING_DIR / "raw_customers.parquet"
CLEANED_CUSTOMERS_FILE = PROCESSING_DIR / "cleaned_customers.parquet"
FINAL_CUSTOMERS_FILE = PROCESSING_DIR / "final_customers.parquet"


@task(retries=1, retry_delay_seconds=300)
def generate_synthetic_data(num_rows: int = 3500) -> Path:
    """Generate synthetic customer records."""
    PROCESSING_DIR.mkdir(parents=True, exist_ok=True)
    
    np.random.seed(42)
    
    customer_ids = [f"CUST{i:05d}" for i in range(1, num_rows + 1)]
    names = [f"Customer_{i}" for i in range(num_rows)]
    emails = [f"customer{i}@example.com" for i in range(num_rows)]
    ages = np.random.randint(18, 80, size=num_rows)
    incomes = np.random.normal(50000, 15000, size=num_rows)
    registration_dates = pd.date_range(start='2020-01-01', periods=num_rows, freq='D')
    
    df = pd.DataFrame({
        'customer_id': customer_ids,
        'name': names,
        'email': emails,
        'age': ages,
        'income': incomes,
        'registration_date': registration_dates,
        'country': np.random.choice(['USA', 'Canada', 'UK', 'Germany', 'France', None], size=num_rows),
        'status': np.random.choice(['active', 'inactive', 'pending', None], size=num_rows)
    })
    
    missing_indices = np.random.choice(num_rows, size=int(num_rows * 0.05), replace=False)
    df.loc[missing_indices[:len(missing_indices)//2], 'email'] = None
    df.loc[missing_indices[len(missing_indices)//2:], 'country'] = None
    
    df.to_parquet(RAW_CUSTOMERS_FILE)
    return RAW_CUSTOMERS_FILE


@task(retries=1, retry_delay_seconds=300)
def explore_raw_data(raw_file: Path) -> dict:
    """Perform exploratory analysis on the raw customer data."""
    df = pd.read_parquet(raw_file)
    
    exploration_results = {
        'total_rows': len(df),
        'total_columns': len(df.columns),
        'columns': list(df.columns),
        'missing_values': df.isnull().sum().to_dict(),
        'data_types': df.dtypes.astype(str).to_dict(),
        'numeric_summary': df.describe().to_dict() if len(df.select_dtypes(include=[np.number]).columns) > 0 else {}
    }
    
    print(f"Exploration Results:")
    print(f"  Total rows: {exploration_results['total_rows']}")
    print(f"  Total columns: {exploration_results['total_columns']}")
    print(f"  Missing values per column: {exploration_results['missing_values']}")
    
    return exploration_results


@task(retries=1, retry_delay_seconds=300)
def clean_data(raw_file: Path) -> Path:
    """Clean and standardize the raw customer dataset."""
    df = pd.read_parquet(raw_file)
    
    df = df.drop_duplicates(subset=['customer_id'])
    
    df['email'] = df['email'].fillna('unknown@example.com')
    df['country'] = df['country'].fillna('Unknown')
    df['status'] = df['status'].fillna('unknown')
    
    df['name'] = df['name'].str.strip().str.title()
    df['email'] = df['email'].str.lower().str.strip()
    df['country'] = df['country'].str.strip().str.title()
    
    df['age'] = df['age'].clip(lower=18, upper=100)
    df['income'] = df['income'].clip(lower=0)
    
    df['registration_date'] = pd.to_datetime(df['registration_date'])
    
    df.to_parquet(CLEANED_CUSTOMERS_FILE)
    return CLEANED_CUSTOMERS_FILE


@task(retries=1, retry_delay_seconds=300)
def calculate_quality_score(cleaned_file: Path) -> dict:
    """Compute completeness, validity, and consistency scores for the cleaned data."""
    df = pd.read_parquet(cleaned_file)
    
    total_cells = df.shape[0] * df.shape[1]
    
    non_null_cells = df.notna().sum().sum()
    completeness_score = non_null_cells / total_cells
    
    valid_emails = df['email'].str.match(r'^[a-zA-Z0-9._%+-]+@[a-zA-Z0-9.-]+\.[a-zA-Z]{2,}$').sum()
    valid_ages = ((df['age'] >= 18) & (df['age'] <= 100)).sum()
    valid_incomes = (df['income'] >= 0).sum()
    
    validity_score = (valid_emails + valid_ages + valid_incomes) / (len(df) * 3)
    
    consistent_names = df['name'].str.match(r'^[A-Z][a-z]+(_[A-Z][a-z]+)*$').sum()
    consistent_countries = df['country'].isin(['USA', 'Canada', 'UK', 'Germany', 'France', 'Unknown']).sum()
    
    consistency_score = (consistent_names + consistent_countries) / (len(df) * 2)
    
    dq_scores = {
        'completeness': round(completeness_score, 4),
        'validity': round(validity_score, 4),
        'consistency': round(consistency_score, 4),
        'overall_score': round((completeness_score + validity_score + consistency_score) / 3, 4),
        'row_count': len(df),
        'column_count': len(df.columns)
    }
    
    return dq_scores


@task(retries=1, retry_delay_seconds=300)
def feature_engineering(cleaned_file: Path) -> Path:
    """Derive additional customer features from the cleaned data."""
    df = pd.read_parquet(cleaned_file)
    
    df['tenure_days'] = (pd.Timestamp.now() - df['registration_date']).dt.days
    
    df['income_bracket'] = pd.cut(
        df['income'],
        bins=[0, 30000, 50000, 75000, 100000, float('inf')],
        labels=['Low', 'Medium', 'High', 'Very High', 'Premium']
    )
    
    df['age_group'] = pd.cut(
        df['age'],
        bins=[0, 25, 35, 50, 65, 100],
        labels=['Young', 'Young Adult', 'Adult', 'Middle Age', 'Senior']
    )
    
    df['customer_value_score'] = (
        (df['income'] / df['income'].max()) * 0.4 +
        (df['tenure_days'] / df['tenure_days'].max()) * 0.3 +
        (df['status'] == 'active').astype(int) * 0.3
    )
    
    df.to_parquet(FINAL_CUSTOMERS_FILE)
    return FINAL_CUSTOMERS_FILE


@task(retries=1, retry_delay_seconds=300)
def save_and_report(dq_scores: dict, final_file: Path) -> tuple:
    """Save final outputs and produce a data-quality report."""
    df = pd.read_parquet(final_file)
    
    timestamp = datetime.now().strftime('%Y%m%d_%H%M%S')
    
    csv_file = PROCESSING_DIR / f"cleaned_customers_{timestamp}.csv"
    df.to_csv(csv_file, index=False)
    
    report = {
        'report_timestamp': timestamp,
        'data_quality_scores': dq_scores,
        'record_count': len(df),
        'column_count': len(df.columns),
        'columns': list(df.columns),
        'file_paths': {
            'csv_export': str(csv_file),
            'final_parquet': str(final_file)
        }
    }
    
    report_file = PROCESSING_DIR / f"dq_report_{timestamp}.json"
    with open(report_file, 'w') as f:
        json.dump(report, f, indent=2)
    
    return csv_file, report_file


@flow(name="customer_dq_scoring_pipeline")
def customer_dq_scoring_pipeline(num_rows: int = 3500):
    """
    Customer Data Quality Scoring Pipeline.
    
    Generates synthetic customer data, cleans it, computes data-quality scores,
    engineers features, and saves final outputs plus a quality report.
    
    Topology: fan_out_fan_in
    """
    raw_file = generate_synthetic_data(num_rows=num_rows)
    
    exploration_future = explore_raw_data.submit(raw_file)
    cleaned_file_future = clean_data.submit(raw_file)
    
    cleaned_file = cleaned_file_future.result()
    
    dq_scores_future = calculate_quality_score.submit(cleaned_file)
    final_file_future = feature_engineering.submit(cleaned_file)
    
    dq_scores = dq_scores_future.result()
    final_file = final_file_future.result()
    
    csv_file, report_file = save_and_report(dq_scores, final_file)
    
    exploration_future.result()
    
    return {
        'raw_file': str(raw_file),
        'cleaned_file': str(cleaned_file),
        'final_file': str(final_file),
        'csv_export': str(csv_file),
        'dq_report': str(report_file)
    }


if __name__ == '__main__':
    # For deployment scheduling, consider using:
    # prefect deployment build customer_dq_scoring_pipeline.py:customer_dq_scoring_pipeline -n "daily-dq-scoring" --cron "0 6 * * *"
    # prefect deployment apply customer_dq_scoring_pipeline-deployment.yaml
    customer_dq_scoring_pipeline()