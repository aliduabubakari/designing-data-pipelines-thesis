import os
import json
import pandas as pd
import numpy as np
from datetime import datetime
from pathlib import Path
from prefect import flow, task


@task(retries=1, retry_delay_seconds=300)
def generate_synthetic_data(num_rows: int = 3500) -> str:
    """Generate synthetic customer records."""
    output_dir = Path("/tmp/airflow_dq_processing")
    output_dir.mkdir(parents=True, exist_ok=True)
    
    # Generate synthetic customer data
    np.random.seed(42)
    data = {
        "customer_id": range(1, num_rows + 1),
        "first_name": [f"Name_{i}" for i in range(num_rows)],
        "last_name": [f"Surname_{i}" for i in range(num_rows)],
        "email": [f"user{i}@example.com" if i % 10 != 0 else None for i in range(num_rows)],
        "phone": [f"555-{i:04d}" if i % 15 != 0 else None for i in range(num_rows)],
        "age": np.random.randint(18, 80, num_rows),
        "income": np.random.normal(50000, 15000, num_rows),
        "registration_date": pd.date_range("2020-01-01", periods=num_rows, freq="H"),
        "city": np.random.choice(["New York", "Los Angeles", "Chicago", "Houston", "Phoenix"], num_rows),
        "state": np.random.choice(["NY", "CA", "IL", "TX", "AZ"], num_rows),
        "zip_code": [f"{np.random.randint(10000, 99999)}" for _ in range(num_rows)]
    }
    
    df = pd.DataFrame(data)
    output_path = output_dir / "raw_customers.parquet"
    df.to_parquet(output_path, index=False)
    
    return str(output_path)


@task(retries=1, retry_delay_seconds=300)
def explore_raw_data(raw_data_path: str) -> None:
    """Perform exploratory analysis on the raw customer data."""
    df = pd.read_parquet(raw_data_path)
    
    # Basic exploration
    print(f"Dataset shape: {df.shape}")
    print(f"Columns: {list(df.columns)}")
    print(f"Missing values per column:\n{df.isnull().sum()}")
    print(f"Data types:\n{df.dtypes}")
    print(f"Basic statistics:\n{df.describe()}")


@task(retries=1, retry_delay_seconds=300)
def clean_data(raw_data_path: str) -> str:
    """Clean and standardize the raw customer dataset."""
    df = pd.read_parquet(raw_data_path)
    
    # Clean the data
    # Remove duplicates
    df = df.drop_duplicates(subset=["customer_id"])
    
    # Handle missing values
    df["email"] = df["email"].fillna("unknown@example.com")
    df["phone"] = df["phone"].fillna("000-0000")
    
    # Standardize text fields
    df["first_name"] = df["first_name"].str.title()
    df["last_name"] = df["last_name"].str.title()
    df["email"] = df["email"].str.lower()
    df["city"] = df["city"].str.title()
    df["state"] = df["state"].str.upper()
    
    # Validate zip codes
    df["zip_code"] = df["zip_code"].str.zfill(5)
    
    # Ensure age is reasonable
    df = df[(df["age"] >= 18) & (df["age"] <= 100)]
    
    # Ensure income is positive
    df = df[df["income"] > 0]
    
    output_dir = Path("/tmp/airflow_dq_processing")
    output_path = output_dir / "cleaned_customers.parquet"
    df.to_parquet(output_path, index=False)
    
    return str(output_path)


@task(retries=1, retry_delay_seconds=300)
def calculate_quality_score(cleaned_data_path: str) -> dict:
    """Compute completeness, validity, and consistency scores for the cleaned data."""
    df = pd.read_parquet(cleaned_data_path)
    
    total_records = len(df)
    
    # Completeness score (percentage of non-null values)
    completeness_scores = {}
    for col in df.columns:
        non_null_count = df[col].notna().sum()
        completeness_scores[col] = (non_null_count / total_records) * 100
    
    overall_completeness = np.mean(list(completeness_scores.values()))
    
    # Validity score (check for valid formats)
    validity_scores = {}
    
    # Email validity
    email_pattern = r'^[a-zA-Z0-9._%+-]+@[a-zA-Z0-9.-]+\.[a-zA-Z]{2,}$'
    valid_emails = df["email"].str.match(email_pattern, na=False).sum()
    validity_scores["email"] = (valid_emails / total_records) * 100
    
    # Phone validity (simple pattern)
    phone_pattern = r'^\d{3}-\d{4}$'
    valid_phones = df["phone"].str.match(phone_pattern, na=False).sum()
    validity_scores["phone"] = (valid_phones / total_records) * 100
    
    # Zip code validity
    zip_pattern = r'^\d{5}$'
    valid_zips = df["zip_code"].str.match(zip_pattern, na=False).sum()
    validity_scores["zip_code"] = (valid_zips / total_records) * 100
    
    overall_validity = np.mean(list(validity_scores.values()))
    
    # Consistency score (check state-city relationships)
    state_city_mapping = {
        "NY": "New York",
        "CA": "Los Angeles",
        "IL": "Chicago",
        "TX": "Houston",
        "AZ": "Phoenix"
    }
    
    consistent_records = 0
    for _, row in df.iterrows():
        if row["state"] in state_city_mapping and row["city"] == state_city_mapping[row["state"]]:
            consistent_records += 1
    
    consistency_score = (consistent_records / total_records) * 100
    
    dq_scores = {
        "completeness": {
            "overall": overall_completeness,
            "by_column": completeness_scores
        },
        "validity": {
            "overall": overall_validity,
            "by_column": validity_scores
        },
        "consistency": consistency_score,
        "overall_score": (overall_completeness + overall_validity + consistency_score) / 3,
        "total_records": total_records,
        "timestamp": datetime.now().isoformat()
    }
    
    return dq_scores


@task(retries=1, retry_delay_seconds=300)
def feature_engineering(cleaned_data_path: str) -> str:
    """Derive additional customer features from the cleaned data."""
    df = pd.read_parquet(cleaned_data_path)
    
    # Create new features
    # Age groups
    df["age_group"] = pd.cut(df["age"], bins=[18, 30, 45, 60, 100], labels=["Young", "Adult", "Middle", "Senior"])
    
    # Income categories
    df["income_category"] = pd.cut(df["income"], bins=[0, 30000, 60000, 100000, float("inf")], 
                                   labels=["Low", "Medium", "High", "Very High"])
    
    # Customer tenure (days since registration)
    df["tenure_days"] = (datetime.now() - df["registration_date"]).dt.days
    
    # Email domain extraction
    df["email_domain"] = df["email"].str.split("@").str[1]
    
    # Phone area code
    df["area_code"] = df["phone"].str[:3]
    
    # Zip code region
    df["zip_region"] = df["zip_code"].str[0]
    
    # Composite score (simple example)
    df["customer_score"] = (df["age"] / 100 + df["income"] / 100000 + df["tenure_days"] / 1000) / 3
    
    output_dir = Path("/tmp/airflow_dq_processing")
    output_path = output_dir / "final_customers.parquet"
    df.to_parquet(output_path, index=False)
    
    return str(output_path)


@task(retries=1, retry_delay_seconds=300)
def save_and_report(dq_scores: dict, final_data_path: str) -> tuple:
    """Save final outputs and produce a data-quality report."""
    # Read final data
    df = pd.read_parquet(final_data_path)
    
    output_dir = Path("/tmp/airflow_dq_processing")
    
    # Save cleaned data as CSV
    timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
    csv_path = output_dir / f"cleaned_customers_{timestamp}.csv"
    df.to_csv(csv_path, index=False)
    
    # Create and save quality report
    report = {
        "pipeline_id": "customer_data_quality_scoring_dag",
        "pipeline_name": "customer_dq_scoring_pipeline",
        "execution_timestamp": datetime.now().isoformat(),
        "data_quality_scores": dq_scores,
        "output_files": {
            "final_customers_parquet": str(final_data_path),
            "cleaned_customers_csv": str(csv_path)
        },
        "summary": {
            "total_records_processed": len(df),
            "overall_dq_score": dq_scores["overall_score"],
            "completeness_score": dq_scores["completeness"]["overall"],
            "validity_score": dq_scores["validity"]["overall"],
            "consistency_score": dq_scores["consistency"]
        }
    }
    
    report_path = output_dir / f"dq_report_{timestamp}.json"
    with open(report_path, "w") as f:
        json.dump(report, f, indent=2)
    
    print(f"Quality report saved to: {report_path}")
    print(f"CSV export saved to: {csv_path}")
    
    return str(csv_path), str(report_path)


@flow(name="customer_dq_scoring_pipeline")
def customer_data_quality_scoring_flow():
    """Customer Data Quality Scoring Pipeline."""
    # Generate synthetic data
    raw_data_path = generate_synthetic_data.submit(num_rows=3500)
    
    # Fan-out: explore raw data and clean data in parallel
    explore_task = explore_raw_data.submit(raw_data_path)
    clean_task = clean_data.submit(raw_data_path)
    
    # Wait for cleaning to complete before fan-out to quality scoring and feature engineering
    cleaned_data_path = clean_task.result()
    
    # Fan-out: calculate quality score and feature engineering in parallel
    quality_task = calculate_quality_score.submit(cleaned_data_path)
    feature_task = feature_engineering.submit(cleaned_data_path)
    
    # Fan-in: save and report using results from both parallel tasks
    dq_scores = quality_task.result()
    final_data_path = feature_task.result()
    
    save_and_report.submit(dq_scores, final_data_path)


if __name__ == "__main__":
    # For deployment scheduling, configure this flow with a schedule in Prefect Cloud/Server
    customer_data_quality_scoring_flow()