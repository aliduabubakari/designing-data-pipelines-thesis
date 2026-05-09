from prefect import flow, task
from datetime import timedelta
import os
import pandas as pd
import json
import re
from prefect import get_run_logger

# Ensure processing directory exists
PROCESSING_DIR = '/tmp/airflow_dq_processing'
os.makedirs(PROCESSING_DIR, exist_ok=True)

@task(retries=1, retry_delay=timedelta(seconds=300))
def generate_synthetic_data(num_rows=3500):
    """Generate synthetic customer records and save as parquet."""
    logger = get_run_logger()
    raw_path = os.path.join(PROCESSING_DIR, 'raw_customers.parquet')
    
    # Generate synthetic data with realistic fields
    data = {
        'customer_id': range(num_rows),
        'name': [f'Customer_{i}' for i in range(num_rows)],
        'email': [f'customer_{i}@example.com' if i % 10 != 0 else None for i in range(num_rows)],
        'age': [20 + (i % 50) for i in range(num_rows)],
        'signup_date': pd.date_range('2020-01-01', periods=num_rows, freq='D'),
        'country': ['US', 'UK', 'CA', 'AU'] * (num_rows // 4) + ['US'] * (num_rows % 4)
    }
    df = pd.DataFrame(data)
    
    # Introduce some data issues
    df.loc[5:15, 'email'] = None  # Missing emails
    df.loc[100:110, 'age'] = 150  # Invalid ages
    df.loc[200:210, 'email'] = 'invalid-email'  # Invalid format
    
    df.to_parquet(raw_path, index=False)
    logger.info(f"Generated {num_rows} synthetic records at {raw_path}")
    return raw_path

@task(retries=1, retry_delay=timedelta(seconds=300))
def explore_raw_data(raw_data_path):
    """Perform exploratory analysis on raw customer data."""
    logger = get_run_logger()
    df = pd.read_parquet(raw_data_path)
    
    logger.info(f"Raw data shape: {df.shape}")
    logger.info(f"Columns: {df.columns.tolist()}")
    logger.info(f"Missing values:\n{df.isnull().sum()}")
    logger.info(f"Data types:\n{df.dtypes}")
    
    # Basic statistics
    logger.info(f"Age statistics: {df['age'].describe().to_dict()}")
    logger.info(f"Country distribution:\n{df['country'].value_counts()}")
    
    # No durable artifact produced
    return None

@task(retries=1, retry_delay=timedelta(seconds=300))
def clean_data(raw_data_path):
    """Clean and standardize the raw customer dataset."""
    logger = get_run_logger()
    cleaned_path = os.path.join(PROCESSING_DIR, 'cleaned_customers.parquet')
    
    df = pd.read_parquet(raw_data_path)
    initial_count = len(df)
    
    # Standardize email: lowercase, validate format
    df['email'] = df['email'].str.lower() if df['email'].dtype == 'object' else df['email']
    email_pattern = r'^[^@]+@[^@]+\.[^@]+$'
    valid_emails = df['email'].str.match(email_pattern, na=False)
    df = df[valid_emails].copy()
    
    # Clean age: clip to reasonable range (18-100)
    df['age'] = df['age'].clip(18, 100)
    
    # Standardize country codes
    df['country'] = df['country'].str.upper()
    
    # Drop duplicates based on customer_id
    df = df.drop_duplicates(subset=['customer_id'], keep='first')
    
    # Ensure signup_date is datetime
    df['signup_date'] = pd.to_datetime(df['signup_date'])
    
    cleaned_count = len(df)
    logger.info(f"Cleaned data: {initial_count} -> {cleaned_count} records")
    logger.info(f"Saved cleaned data to {cleaned_path}")
    
    df.to_parquet(cleaned_path, index=False)
    return cleaned_path

@task(retries=1, retry_delay=timedelta(seconds=300))
def calculate_quality_score(cleaned_data_path):
    """Compute completeness, validity, and consistency scores."""
    logger = get_run_logger()
    df = pd.read_parquet(cleaned_data_path)
    total_records = len(df)
    
    # Completeness: percentage of non-null values across all fields
    non_null_counts = df.count().sum()
    total_cells = total_records * len(df.columns)
    completeness = non_null_counts / total_cells if total_cells > 0 else 0
    
    # Validity: percentage of records passing validation rules
    valid_age = df['age'].between(18, 100)
    valid_email = df['email'].str.match(r'^[^@]+@[^@]+\.[^@]+$', na=False)
    valid_country = df['country'].isin(['US', 'UK', 'CA', 'AU'])
    valid_signup = df['signup_date'] <= pd.Timestamp.today()
    
    validity_mask = valid_age & valid_email & valid_country & valid_signup
    validity = validity_mask.mean()
    
    # Consistency: check for logical contradictions
    # (e.g., signup_date not in future, age consistent with signup)
    today = pd.Timestamp.today().normalize()
    age_consistent = (today - df['signup_date']).dt.days / 365.25 >= (df['age'] - 18)
    consistency = age_consistent.mean()
    
    dq_scores = {
        'completeness': round(completeness, 4),
        'validity': round(validity, 4),
        'consistency': round(consistency, 4),
        'overall_score': round((completeness + validity + consistency) / 3, 4),
        'total_records': total_records,
        'valid_records': int(validity_mask.sum())
    }
    
    logger.info(f"Quality scores: {dq_scores}")
    return dq_scores

@task(retries=1, retry_delay=timedelta(seconds=300))
def feature_engineering(cleaned_data_path):
    """Derive additional customer features from cleaned data."""
    logger = get_run_logger()
    final_path = os.path.join(PROCESSING_DIR, 'final_customers.parquet')
    
    df = pd.read_parquet(cleaned_data_path)
    
    # Extract email domain
    df['email_domain'] = df['email'].str.split('@').str[1]
    
    # Calculate tenure in days
    today = pd.Timestamp.today().normalize()
    df['tenure_days'] = (today - df['signup_date']).dt.days
    
    # Age group segmentation
    bins = [0, 25, 35, 50, 100]
    labels = ['18-25', '26-35', '36-50', '51+']
    df['age_group'] = pd.cut(df['age'], bins=bins, labels=labels, right=False)
    
    # Country region mapping
    region_map = {
        'US': 'North America',
        'UK': 'Europe',
        'CA': 'North America',
        'AU': 'Oceania'
    }
    df['region'] = df['country'].map(region_map).fillna('Other')
    
    # Signup year/month
    df['signup_year'] = df['signup_date'].dt.year
    df['signup_month'] = df['signup_date'].dt.month
    
    logger.info(f"Added features: {set(df.columns) - set(pd.read_parquet(cleaned_data_path).columns)}")
    logger.info(f"Saved final data to {final_path}")
    
    df.to_parquet(final_path, index=False)
    return final_path

@task(retries=1, retry_delay=timedelta(seconds=300))
def save_and_report(dq_scores, final_customers_path):
    """Save final outputs and produce data-quality report."""
    logger = get_run_logger()
    
    # Export cleaned data to CSV (using fixed path as per spec)
    cleaned_path = os.path.join(PROCESSING_DIR, 'cleaned_customers.parquet')
    csv_path = os.path.join(PROCESSING_DIR, 'cleaned_customers.csv')
    df_cleaned = pd.read_parquet(cleaned_path)
    df_cleaned.to_csv(csv_path, index=False)
    logger.info(f"Exported cleaned data to {csv_path}")
    
    # Generate quality report
    report = {
        'pipeline': 'customer_data_quality_scoring_dag',
        'timestamp': pd.Timestamp.now().isoformat(),
        'quality_scores': dq_scores,
        'artifacts': {
            'cleaned_data_csv': csv_path,
            'final_customers_parquet': final_customers_path,
            'cleaned_data_parquet': cleaned_path
        }
    }
    
    # Save report with timestamp
    report_path = os.path.join(PROCESSING_DIR, f"dq_report_{pd.Timestamp.now().strftime('%Y%m%d_%H%M%S')}.json")
    with open(report_path, 'w') as f:
        json.dump(report, f, indent=2)
    logger.info(f"Saved quality report to {report_path}")
    
    return report_path

@flow
def customer_dq_scoring_pipeline():
    """
    Customer Data Quality Scoring Pipeline.
    Pattern: fan_out_fan_in with exploratory side branch.
    """
    # Entry point
    raw_data = generate_synthetic_data.submit()
    
    # Parallel branch: exploration (side branch) and cleaning
    explore_raw_data.submit(raw_data)
    clean_future = clean_data.submit(raw_data)
    
    # Fan-out: parallel quality scoring and feature engineering
    quality_score_future = calculate_quality_score.submit(clean_future)
    feature_eng_future = feature_engineering.submit(clean_future)
    
    # Fan-in: save and report depends on both parallel branches
    save_and_report.submit(quality_score_future, feature_eng_future)

if __name__ == '__main__':
    # Local execution
    customer_dq_scoring_pipeline()
    # Note: For production scheduling, deploy with a schedule like:
    # prefect deployment build customer_dq_scoring_pipeline:customer_dq_scoring_pipeline -n dq-scoring -q default
    # Then apply a schedule via Prefect UI or CLI if needed.