import os
import json
import pandas as pd
import numpy as np
from datetime import datetime, timedelta
from prefect import flow, task
from typing import Dict, Any, Tuple

# Constants
PROCESSING_DIR = "/tmp/airflow_dq_processing"
RAW_DATA_PATH = os.path.join(PROCESSING_DIR, "raw_customers.parquet")
CLEANED_DATA_PATH = os.path.join(PROCESSING_DIR, "cleaned_customers.parquet")
FINAL_DATA_PATH = os.path.join(PROCESSING_DIR, "final_customers.parquet")


@task(
    name="generate_synthetic_data",
    retries=1,
    retry_delay_seconds=300,  # 5 minutes
)
def generate_synthetic_data(num_rows: int = 3500) -> str:
    """Generate synthetic customer records."""
    # Create processing directory if it doesn't exist
    os.makedirs(PROCESSING_DIR, exist_ok=True)
    
    # Generate synthetic data
    np.random.seed(42)
    data = {
        'customer_id': range(1, num_rows + 1),
        'first_name': [f'Customer_{i}' for i in range(num_rows)],
        'last_name': [f'LastName_{i}' for i in range(num_rows)],
        'email': [f'customer{i}@example.com' for i in range(num_rows)],
        'age': np.random.randint(18, 80, num_rows),
        'income': np.random.normal(50000, 15000, num_rows),
        'signup_date': pd.date_range('2020-01-01', periods=num_rows, freq='D'),
        'is_active': np.random.choice([True, False], num_rows, p=[0.8, 0.2])
    }
    
    # Introduce some data quality issues
    for i in range(int(num_rows * 0.05)):  # 5% missing emails
        data['email'][i] = None
    for i in range(int(num_rows * 0.03)):  # 3% invalid ages
        data['age'][i] = np.random.choice([-1, 150, 200])
    
    df = pd.DataFrame(data)
    
    # Save to parquet
    df.to_parquet(RAW_DATA_PATH, index=False)
    
    return RAW_DATA_PATH


@task(
    name="explore_raw_data",
    retries=1,
    retry_delay_seconds=300,  # 5 minutes
)
def explore_raw_data(raw_data_path: str) -> None:
    """Perform exploratory analysis on the raw customer data."""
    df = pd.read_parquet(raw_data_path)
    
    # Basic statistics
    print("Dataset shape:", df.shape)
    print("\nData types:")
    print(df.dtypes)
    print("\nMissing values:")
    print(df.isnull().sum())
    print("\nBasic statistics:")
    print(df.describe())
    
    # Check for data quality issues
    print("\nData Quality Observations:")
    print(f"Customers with invalid age (< 0 or > 120): {sum((df['age'] < 0) | (df['age'] > 120))}")
    print(f"Customers with missing email: {df['email'].isnull().sum()}")
    print(f"Duplicate customer IDs: {df['customer_id'].duplicated().sum()}")


@task(
    name="clean_data",
    retries=1,
    retry_delay_seconds=300,  # 5 minutes
)
def clean_data(raw_data_path: str) -> str:
    """Clean and standardize the raw customer dataset."""
    df = pd.read_parquet(raw_data_path)
    
    # Clean age column - remove invalid ages and impute with median
    valid_age_mask = (df['age'] >= 0) & (df['age'] <= 120)
    median_age = df.loc[valid_age_mask, 'age'].median()
    df.loc[~valid_age_mask, 'age'] = median_age
    
    # Clean email - standardize format and fill missing
    df['email'] = df['email'].str.lower().str.strip()
    df['email'] = df['email'].fillna('unknown@example.com')
    
    # Clean income - cap extreme outliers
    q1 = df['income'].quantile(0.25)
    q3 = df['income'].quantile(0.75)
    iqr = q3 - q1
    lower_bound = q1 - 1.5 * iqr
    upper_bound = q3 + 1.5 * iqr
    df['income'] = df['income'].clip(lower_bound, upper_bound)
    
    # Ensure no duplicates
    df = df.drop_duplicates(subset=['customer_id'], keep='first')
    
    # Save cleaned data
    df.to_parquet(CLEANED_DATA_PATH, index=False)
    
    return CLEANED_DATA_PATH


@task(
    name="calculate_quality_score",
    retries=1,
    retry_delay_seconds=300,  # 5 minutes
)
def calculate_quality_score(cleaned_data_path: str) -> Dict[str, float]:
    """Compute completeness, validity, and consistency scores for the cleaned data."""
    df = pd.read_parquet(cleaned_data_path)
    
    # Completeness score (percentage of non-null values)
    completeness = (1 - df.isnull().sum().sum() / (df.shape[0] * df.shape[1])) * 100
    
    # Validity score (percentage of valid values)
    validity_scores = []
    
    # Age validity
    valid_age = sum((df['age'] >= 0) & (df['age'] <= 120)) / len(df) * 100
    validity_scores.append(valid_age)
    
    # Email validity (basic check)
    email_pattern = df['email'].str.contains('@', na=False)
    valid_email = sum(email_pattern) / len(df) * 100
    validity_scores.append(valid_email)
    
    # Income validity (positive values)
    valid_income = sum(df['income'] > 0) / len(df) * 100
    validity_scores.append(valid_income)
    
    validity = np.mean(validity_scores)
    
    # Consistency score (check for logical consistency)
    consistency_scores = []
    
    # Customer ID uniqueness
    id_unique = df['customer_id'].nunique() / len(df) * 100
    consistency_scores.append(id_unique)
    
    # Date consistency (signup_date not in future)
    valid_dates = sum(df['signup_date'] <= pd.Timestamp.now()) / len(df) * 100
    consistency_scores.append(valid_dates)
    
    consistency = np.mean(consistency_scores)
    
    dq_scores = {
        'completeness_score': round(completeness, 2),
        'validity_score': round(validity, 2),
        'consistency_score': round(consistency, 2),
        'overall_score': round((completeness + validity + consistency) / 3, 2)
    }
    
    return dq_scores


@task(
    name="feature_engineering",
    retries=1,
    retry_delay_seconds=300,  # 5 minutes
)
def feature_engineering(cleaned_data_path: str) -> str:
    """Derive additional customer features from the cleaned data."""
    df = pd.read_parquet(cleaned_data_path)
    
    # Create age groups
    df['age_group'] = pd.cut(
        df['age'],
        bins=[0, 25, 35, 50, 65, 120],
        labels=['18-25', '26-35', '36-50', '51-65', '65+']
    )
    
    # Create income categories
    df['income_category'] = pd.cut(
        df['income'],
        bins=[0, 30000, 50000, 75000, 100000, float('inf')],
        labels=['Low', 'Medium-Low', 'Medium', 'Medium-High', 'High']
    )
    
    # Calculate tenure (days since signup)
    df['tenure_days'] = (pd.Timestamp.now() - df['signup_date']).dt.days
    
    # Create email domain feature
    df['email_domain'] = df['email'].str.split('@').str[1]
    
    # Create activity score
    df['activity_score'] = np.where(
        df['is_active'],
        np.where(df['tenure_days'] > 365, 100, df['tenure_days'] / 365 * 100),
        0
    )
    
    # Save final data
    df.to_parquet(FINAL_DATA_PATH, index=False)
    
    return FINAL_DATA_PATH


@task(
    name="save_and_report",
    retries=1,
    retry_delay_seconds=300,  # 5 minutes
)
def save_and_report(dq_scores: Dict[str, float], final_data_path: str) -> Tuple[str, str]:
    """Save final outputs and produce a data-quality report."""
    # Read final data
    df = pd.read_parquet(final_data_path)
    
    # Generate timestamp for filenames
    timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
    
    # Save CSV export
    csv_path = os.path.join(PROCESSING_DIR, f"cleaned_customers_{timestamp}.csv")
    df.to_csv(csv_path, index=False)
    
    # Create quality report
    report = {
        'report_timestamp': datetime.now().isoformat(),
        'data_quality_scores': dq_scores,
        'dataset_info': {
            'total_records': len(df),
            'total_columns': len(df.columns),
            'columns': list(df.columns)
        },
        'feature_summary': {
            'age_groups': df['age_group'].value_counts().to_dict(),
            'income_categories': df['income_category'].value_counts().to_dict(),
            'active_customers': int(df['is_active'].sum()),
            'average_tenure_days': float(df['tenure_days'].mean())
        }
    }
    
    # Save quality report
    report_path = os.path.join(PROCESSING_DIR, f"dq_report_{timestamp}.json")
    with open(report_path, 'w') as f:
        json.dump(report, f, indent=2, default=str)
    
    print(f"Data Quality Report saved to: {report_path}")
    print(f"Overall Data Quality Score: {dq_scores['overall_score']}%")
    
    return csv_path, report_path


@flow(
    name="customer_dq_scoring_pipeline",
    flow_run_name="customer-data-quality-{date}",
)
def customer_data_quality_scoring_flow(num_rows: int = 3500) -> Tuple[str, str]:
    """
    Generate synthetic customer data, clean it, compute data-quality scores,
    engineer features, and save final outputs plus a quality report.
    """
    # Generate synthetic data
    raw_data_path = generate_synthetic_data(num_rows=num_rows)
    
    # Fan-out: explore raw data and clean data in parallel
    explore_future = explore_raw_data.submit(raw_data_path)
    clean_future = clean_data.submit(raw_data_path)
    
    # Wait for clean data to complete
    cleaned_data_path = clean_future.result()
    
    # Fan-out: calculate quality score and feature engineering in parallel
    quality_future = calculate_quality_score.submit(cleaned_data_path)
    feature_future = feature_engineering.submit(cleaned_data_path)
    
    # Fan-in: gather results for final save and report
    dq_scores = quality_future.result()
    final_data_path = feature_future.result()
    
    # Save and report
    csv_path, report_path = save_and_report.submit(dq_scores, final_data_path).result()
    
    return csv_path, report_path


if __name__ == "__main__":
    # For deployment scheduling, configure via Prefect UI/CLI with appropriate cron expression
    customer_data_quality_scoring_flow()