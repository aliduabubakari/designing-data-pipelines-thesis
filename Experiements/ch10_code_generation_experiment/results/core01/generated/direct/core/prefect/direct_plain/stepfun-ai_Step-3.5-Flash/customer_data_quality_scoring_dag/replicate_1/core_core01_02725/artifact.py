from prefect import flow, task
from datetime import timedelta
import pandas as pd
import numpy as np
import os
import json
from pathlib import Path

# Processing directory
PROCESSING_DIR = Path("/tmp/airflow_dq_processing")


@task(retries=1, retry_delay=timedelta(minutes=5))
def generate_synthetic_data(num_rows: int = 3500) -> Path:
    """Generate synthetic customer records and save as parquet."""
    os.makedirs(PROCESSING_DIR, exist_ok=True)
    output_path = PROCESSING_DIR / "raw_customers.parquet"
    
    # Generate synthetic data
    np.random.seed(42)
    data = {
        "customer_id": range(1, num_rows + 1),
        "name": [f"Customer_{i}" for i in range(1, num_rows + 1)],
        "email": [f"customer{i}@example.com" if i % 10 != 0 else None for i in range(1, num_rows + 1)],
        "age": np.random.randint(18, 80, num_rows),
        "signup_date": pd.date_range("2020-01-01", periods=num_rows, freq="D"),
        "country": np.random.choice(["USA", "UK", "Canada", "Australia"], num_rows),
        "revenue": np.random.uniform(100, 10000, num_rows).round(2)
    }
    df = pd.DataFrame(data)
    
    # Introduce some data quality issues
    df.loc[df.sample(frac=0.05).index, "age"] = np.nan
    df.loc[df.sample(frac=0.03).index, "country"] = None
    df.loc[df.sample(frac=0.02).index, "revenue"] = -1
    
    df.to_parquet(output_path, index=False)
    return output_path


@task(retries=1, retry_delay=timedelta(minutes=5))
def explore_raw_data(raw_path: Path) -> None:
    """Perform exploratory analysis on raw customer data."""
    df = pd.read_parquet(raw_path)
    print(f"Raw data shape: {df.shape}")
    print(f"Columns: {df.columns.tolist()}")
    print(f"Missing values:\n{df.isnull().sum()}")
    print(f"Data types:\n{df.dtypes}")
    print(f"Basic stats:\n{df.describe()}")


@task(retries=1, retry_delay=timedelta(minutes=5))
def clean_data(raw_path: Path) -> Path:
    """Clean and standardize the raw customer dataset."""
    output_path = PROCESSING_DIR / "cleaned_customers.parquet"
    df = pd.read_parquet(raw_path)
    
    # Standardize column names
    df.columns = df.columns.str.lower().str.strip()
    
    # Clean email: ensure valid format or None
    email_pattern = r'^[a-zA-Z0-9._%+-]+@[a-zA-Z0-9.-]+\.[a-zA-Z]{2,}$'
    df['email'] = df['email'].where(
        df['email'].str.match(email_pattern, na=False), 
        None
    )
    
    # Clean age: ensure between 18 and 80, else impute with median
    age_median = df['age'].median()
    df['age'] = df['age'].clip(18, 80).fillna(age_median).astype(int)
    
    # Clean country: ensure valid values, else set to 'Unknown'
    valid_countries = ["USA", "UK", "Canada", "Australia"]
    df['country'] = df['country'].where(
        df['country'].isin(valid_countries), 
        "Unknown"
    )
    
    # Clean revenue: ensure non-negative, else impute with median
    revenue_median = df['revenue'].median()
    df['revenue'] = df['revenue'].where(
        df['revenue'] >= 0, 
        revenue_median
    ).round(2)
    
    # Convert signup_date to datetime
    df['signup_date'] = pd.to_datetime(df['signup_date'])
    
    df.to_parquet(output_path, index=False)
    return output_path


@task(retries=1, retry_delay=timedelta(minutes=5))
def calculate_quality_score(cleaned_path: Path) -> dict:
    """Compute completeness, validity, and consistency scores."""
    df = pd.read_parquet(cleaned_path)
    total_records = len(df)
    total_fields = len(df.columns) * total_records
    
    # Completeness: percentage of non-null values
    non_null = df.count().sum()
    completeness = (non_null / total_fields) * 100
    
    # Validity: percentage of values that meet business rules
    valid_email = df['email'].str.match(r'^[a-zA-Z0-9._%+-]+@[a-zA-Z0-9.-]+\.[a-zA-Z]{2,}$', na=False).sum()
    valid_age = ((df['age'] >= 18) & (df['age'] <= 80)).sum()
    valid_country = df['country'].isin(["USA", "UK", "Canada", "Australia", "Unknown"]).sum()
    valid_revenue = (df['revenue'] >= 0).sum()
    
    valid_values = valid_email + valid_age + valid_country + valid_revenue
    validity = (valid_values / total_fields) * 100
    
    # Consistency: check for duplicate customer_ids
    duplicate_ids = df['customer_id'].duplicated().sum()
    consistency = (1 - (duplicate_ids / total_records)) * 100
    
    scores = {
        "completeness": round(completeness, 2),
        "validity": round(validity, 2),
        "consistency": round(consistency, 2),
        "overall_score": round((completeness + validity + consistency) / 3, 2)
    }
    return scores


@task(retries=1, retry_delay=timedelta(minutes=5))
def feature_engineering(cleaned_path: Path) -> Path:
    """Derive additional customer features from cleaned data."""
    output_path = PROCESSING_DIR / "final_customers.parquet"
    df = pd.read_parquet(cleaned_path)
    
    # Engineer features
    df['name_length'] = df['name'].str.len()
    df['email_domain'] = df['email'].str.split('@').str[1] if df['email'].notna().any() else None
    df['signup_year'] = df['signup_date'].dt.year
    df['signup_month'] = df['signup_date'].dt.month
    df['revenue_bucket'] = pd.cut(
        df['revenue'], 
        bins=[0, 1000, 5000, 10000, float('inf')], 
        labels=['low', 'medium', 'high', 'very_high']
    )
    df['is_active'] = (df['revenue'] > 0) & (df['email'].notna())
    
    df.to_parquet(output_path, index=False)
    return output_path


@task(retries=1, retry_delay=timedelta(minutes=5))
def save_and_report(dq_scores: dict, final_customers_path: Path) -> None:
    """Save final outputs and produce a data-quality report."""
    # Export cleaned data to CSV (using cleaned_customers.parquet)
    cleaned_path = PROCESSING_DIR / "cleaned_customers.parquet"
    if cleaned_path.exists():
        cleaned_df = pd.read_parquet(cleaned_path)
        csv_path = PROCESSING_DIR / f"cleaned_customers_{pd.Timestamp.now().strftime('%Y%m%d_%H%M%S')}.csv"
        cleaned_df.to_csv(csv_path, index=False)
    
    # Save final customers as CSV
    final_csv_path = PROCESSING_DIR / f"final_customers_{pd.Timestamp.now().strftime('%Y%m%d_%H%M%S')}.csv"
    final_df = pd.read_parquet(final_customers_path)
    final_df.to_csv(final_csv_path, index=False)
    
    # Create quality report
    report = {
        "generated_at": pd.Timestamp.now().isoformat(),
        "data_quality_scores": dq_scores,
        "files_created": [
            str(csv_path) if cleaned_path.exists() else None,
            str(final_csv_path)
        ],
        "summary": f"Overall data quality score: {dq_scores['overall_score']}%"
    }
    
    report_path = PROCESSING_DIR / f"dq_report_{pd.Timestamp.now().strftime('%Y%m%d_%H%M%S')}.json"
    with open(report_path, 'w') as f:
        json.dump(report, f, indent=2)


@flow(name="customer_dq_scoring_pipeline")
def customer_dq_scoring_pipeline():
    """
    Customer Data Quality Scoring Pipeline.
    
    Generates synthetic data, cleans it, computes quality scores, engineers features,
    and saves final outputs with quality report.
    
    Note: Schedule deployment via Prefect deployments if needed.
    """
    # Step 1: Generate synthetic data
    raw_path = generate_synthetic_data()
    
    # Step 2: Explore raw data (side branch - runs in parallel with clean_data)
    explore_raw_data(raw_path)
    
    # Step 3: Clean data
    cleaned_path = clean_data(raw_path)
    
    # Step 4 & 5: Fan-out - parallel processing of cleaned data
    dq_scores_future = calculate_quality_score.submit(cleaned_path)
    final_customers_future = feature_engineering.submit(cleaned_path)
    
    # Gather results from parallel tasks
    dq_scores = dq_scores_future.result()
    final_customers_path = final_customers_future.result()
    
    # Step 6: Save and report (fan-in)
    save_and_report(dq_scores, final_customers_path)


if __name__ == "__main__":
    customer_dq_scoring_pipeline()