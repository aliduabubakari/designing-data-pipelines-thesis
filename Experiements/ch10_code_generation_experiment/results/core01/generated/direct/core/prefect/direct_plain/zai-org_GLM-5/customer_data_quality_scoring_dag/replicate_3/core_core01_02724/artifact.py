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
    
    customer_ids = np.arange(1, num_rows + 1)
    first_names = [f"Customer_{i}" for i in range(num_rows)]
    last_names = [f"Last_{i}" for i in range(num_rows)]
    emails = [f"customer{i}@example.com" for i in range(num_rows)]
    ages = np.random.randint(18, 80, num_rows)
    incomes = np.random.uniform(20000, 150000, num_rows)
    signup_dates = pd.date_range(start='2020-01-01', periods=num_rows, freq='D')
    
    df = pd.DataFrame({
        'customer_id': customer_ids,
        'first_name': first_names,
        'last_name': last_names,
        'email': emails,
        'age': ages,
        'income': incomes,
        'signup_date': signup_dates,
        'country': np.random.choice(['USA', 'Canada', 'UK', 'Germany', 'France'], num_rows),
        'status': np.random.choice(['active', 'inactive', 'pending'], num_rows)
    })
    
    missing_indices = np.random.choice(num_rows, size=int(num_rows * 0.05), replace=False)
    df.loc[missing_indices[:len(missing_indices)//2], 'income'] = np.nan
    df.loc[missing_indices[len(missing_indices)//2:], 'age'] = np.nan
    
    df.to_parquet(RAW_CUSTOMERS_FILE)
    print(f"Generated synthetic data: {RAW_CUSTOMERS_FILE}")
    return RAW_CUSTOMERS_FILE


@task(retries=1, retry_delay_seconds=300)
def explore_raw_data(input_file: Path) -> dict:
    """Perform exploratory analysis on the raw customer data."""
    df = pd.read_parquet(input_file)
    
    exploration_results = {
        'row_count': len(df),
        'column_count': len(df.columns),
        'columns': list(df.columns),
        'dtypes': {col: str(dtype) for col, dtype in df.dtypes.items()},
        'missing_values': {col: int(df[col].isna().sum()) for col in df.columns},
        'missing_percentage': {col: float(df[col].isna().mean() * 100) for col in df.columns}
    }
    
    print(f"Exploration Results for {input_file}:")
    print(f"  Rows: {exploration_results['row_count']}")
    print(f"  Columns: {exploration_results['column_count']}")
    print(f"  Missing values: {exploration_results['missing_values']}")
    
    return exploration_results


@task(retries=1, retry_delay_seconds=300)
def clean_data(input_file: Path) -> Path:
    """Clean and standardize the raw customer dataset."""
    df = pd.read_parquet(input_file)
    
    df['income'] = df['income'].fillna(df['income'].median())
    df['age'] = df['age'].fillna(df['age'].median())
    
    df['first_name'] = df['first_name'].str.strip().str.title()
    df['last_name'] = df['last_name'].str.strip().str.title()
    df['email'] = df['email'].str.strip().str.lower()
    df['country'] = df['country'].str.strip().str.upper()
    df['status'] = df['status'].str.strip().str.lower()
    
    df = df.drop_duplicates(subset=['customer_id'])
    
    df['email_valid'] = df['email'].str.contains(r'^[^@]+@[^@]+\.[^@]+$', regex=True)
    
    df.to_parquet(CLEANED_CUSTOMERS_FILE)
    print(f"Cleaned data saved to: {CLEANED_CUSTOMERS_FILE}")
    return CLEANED_CUSTOMERS_FILE


@task(retries=1, retry_delay_seconds=300)
def calculate_quality_score(input_file: Path) -> dict:
    """Compute completeness, validity, and consistency scores for the cleaned data."""
    df = pd.read_parquet(input_file)
    total_cells = df.shape[0] * df.shape[1]
    
    non_null_cells = df.count().sum()
    completeness_score = (non_null_cells / total_cells) * 100
    
    valid_emails = df['email_valid'].sum()
    email_validity = (valid_emails / len(df)) * 100
    
    valid_ages = ((df['age'] >= 18) & (df['age'] <= 100)).sum()
    age_validity = (valid_ages / len(df)) * 100
    
    valid_income = (df['income'] > 0).sum()
    income_validity = (valid_income / len(df)) * 100
    
    validity_score = (email_validity + age_validity + income_validity) / 3
    
    country_consistency = (df['country'].str.isupper()).sum()
    country_score = (country_consistency / len(df)) * 100
    
    valid_status = df['status'].isin(['active', 'inactive', 'pending']).sum()
    status_score = (valid_status / len(df)) * 100
    
    consistency_score = (country_score + status_score) / 2
    
    dq_scores = {
        'completeness_score': round(completeness_score, 2),
        'validity_score': round(validity_score, 2),
        'consistency_score': round(consistency_score, 2),
        'overall_score': round((completeness_score + validity_score + consistency_score) / 3, 2),
        'row_count': len(df),
        'column_count': len(df.columns),
        'timestamp': datetime.now().isoformat()
    }
    
    print(f"Data Quality Scores: {dq_scores}")
    return dq_scores


@task(retries=1, retry_delay_seconds=300)
def feature_engineering(input_file: Path) -> Path:
    """Derive additional customer features from the cleaned data."""
    df = pd.read_parquet(input_file)
    
    current_date = datetime.now()
    df['tenure_days'] = (current_date - pd.to_datetime(df['signup_date'])).dt.days
    
    df['income_bracket'] = pd.cut(
        df['income'],
        bins=[0, 40000, 80000, 120000, float('inf')],
        labels=['low', 'medium', 'high', 'premium']
    )
    
    df['age_group'] = pd.cut(
        df['age'],
        bins=[0, 25, 35, 50, 65, 100],
        labels=['young', 'young_adult', 'middle_aged', 'senior', 'elderly']
    )
    
    df['customer_value_score'] = (
        (df['income'] / df['income'].max()) * 0.5 +
        (df['tenure_days'] / df['tenure_days'].max()) * 0.3 +
        (df['status'] == 'active').astype(int) * 0.2
    ) * 100
    
    df['email_domain'] = df['email'].str.split('@').str[1]
    
    df.to_parquet(FINAL_CUSTOMERS_FILE)
    print(f"Feature-engineered data saved to: {FINAL_CUSTOMERS_FILE}")
    return FINAL_CUSTOMERS_FILE


@task(retries=1, retry_delay_seconds=300)
def save_and_report(dq_scores: dict, final_file: Path) -> tuple:
    """Save final outputs and produce a data-quality report."""
    timestamp = datetime.now().strftime('%Y%m%d_%H%M%S')
    
    df = pd.read_parquet(final_file)
    
    csv_file = PROCESSING_DIR / f"cleaned_customers_{timestamp}.csv"
    df.to_csv(csv_file, index=False)
    
    report = {
        'report_timestamp': timestamp,
        'data_quality_scores': dq_scores,
        'file_info': {
            'raw_file': str(RAW_CUSTOMERS_FILE),
            'cleaned_file': str(CLEANED_CUSTOMERS_FILE),
            'final_file': str(FINAL_CUSTOMERS_FILE),
            'csv_export': str(csv_file)
        },
        'summary_statistics': {
            'total_customers': len(df),
            'active_customers': int((df['status'] == 'active').sum()),
            'inactive_customers': int((df['status'] == 'inactive').sum()),
            'pending_customers': int((df['status'] == 'pending').sum())
        }
    }
    
    report_file = PROCESSING_DIR / f"dq_report_{timestamp}.json"
    with open(report_file, 'w') as f:
        json.dump(report, f, indent=2)
    
    print(f"CSV export saved to: {csv_file}")
    print(f"DQ Report saved to: {report_file}")
    
    return csv_file, report_file


@flow(name="customer_dq_scoring_pipeline")
def customer_dq_scoring_pipeline(num_rows: int = 3500):
    """
    Customer Data Quality Scoring Pipeline.
    
    Topology: fan_out_fan_in
    - generate_synthetic_data -> explore_raw_data (side branch)
    - generate_synthetic_data -> clean_data
    - clean_data -> calculate_quality_score (fan out)
    - clean_data -> feature_engineering (fan out)
    - calculate_quality_score -> save_and_report (fan in)
    - feature_engineering -> save_and_report (fan in)
    """
    raw_file = generate_synthetic_data(num_rows=num_rows)
    
    explore_future = explore_raw_data.submit(raw_file)
    cleaned_file_future = clean_data.submit(raw_file)
    
    cleaned_file = cleaned_file_future.result()
    
    dq_scores_future = calculate_quality_score.submit(cleaned_file)
    final_file_future = feature_engineering.submit(cleaned_file)
    
    dq_scores = dq_scores_future.result()
    final_file = final_file_future.result()
    
    output_files = save_and_report(dq_scores, final_file)
    
    explore_future.result()
    
    return output_files


if __name__ == '__main__':
    # For deployment scheduling, use Prefect CLI:
    # prefect deployment build customer_dq_scoring_pipeline:customer_dq_scoring_pipeline \
    #   --name "customer-dq-scoring" --cron "0 2 * * *" --apply
    # Or use RRule for more complex schedules:
    # prefect deployment build ... --rrule "FREQ=DAILY;BYHOUR=2"
    customer_dq_scoring_pipeline()