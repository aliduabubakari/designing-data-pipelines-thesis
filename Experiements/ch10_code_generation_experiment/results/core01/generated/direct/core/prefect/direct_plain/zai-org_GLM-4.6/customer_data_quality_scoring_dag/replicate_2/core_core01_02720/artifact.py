import json
import os
import subprocess
import time
from datetime import datetime
from pathlib import Path
from typing import Dict, Any

import pandas as pd
import requests
from prefect import flow, task


@task(retries=1, retry_delay_seconds=300)
def generate_synthetic_data(num_rows: int = 3500) -> str:
    """Generate synthetic customer records."""
    output_path = "/tmp/airflow_dq_processing/raw_customers.parquet"
    
    # Ensure directory exists
    os.makedirs(os.path.dirname(output_path), exist_ok=True)
    
    # Generate synthetic data
    import numpy as np
    np.random.seed(42)
    
    data = {
        "customer_id": range(1, num_rows + 1),
        "first_name": [f"Customer_{i}" for i in range(num_rows)],
        "last_name": [f"LastName_{i}" for i in range(num_rows)],
        "email": [f"customer{i}@example.com" if i % 10 != 0 else None for i in range(num_rows)],
        "phone": [f"555-{i:04d}" if i % 15 != 0 else None for i in range(num_rows)],
        "age": np.random.randint(18, 80, num_rows),
        "income": np.random.normal(50000, 15000, num_rows),
        "registration_date": pd.date_range("2020-01-01", periods=num_rows, freq="H"),
        "last_purchase_date": pd.date_range("2023-01-01", periods=num_rows, freq="D") + 
                              pd.to_timedelta(np.random.randint(0, 365, num_rows), unit="D"),
        "total_purchases": np.random.poisson(10, num_rows),
        "avg_purchase_value": np.random.gamma(2, 50, num_rows)
    }
    
    df = pd.DataFrame(data)
    df.to_parquet(output_path, index=False)
    
    return output_path


@task(retries=1, retry_delay_seconds=300)
def explore_raw_data(raw_data_path: str) -> Dict[str, Any]:
    """Perform exploratory analysis on the raw customer data."""
    df = pd.read_parquet(raw_data_path)
    
    exploration_results = {
        "total_records": len(df),
        "columns": list(df.columns),
        "data_types": df.dtypes.to_dict(),
        "null_counts": df.isnull().sum().to_dict(),
        "basic_stats": df.describe().to_dict(),
        "exploration_timestamp": datetime.now().isoformat()
    }
    
    # Print exploration results (observational)
    print("=== Raw Data Exploration Results ===")
    print(f"Total records: {exploration_results['total_records']}")
    print(f"Columns: {exploration_results['columns']}")
    print(f"Null counts: {exploration_results['null_counts']}")
    
    return exploration_results


@task(retries=1, retry_delay_seconds=300)
def clean_data(raw_data_path: str) -> str:
    """Clean and standardize the raw customer dataset."""
    df = pd.read_parquet(raw_data_path)
    
    # Clean email addresses
    df["email"] = df["email"].str.lower().str.strip()
    
    # Standardize phone format
    df["phone"] = df["phone"].str.replace(r"[^\d]", "", regex=True)
    
    # Handle missing values
    df["email"].fillna("unknown@example.com", inplace=True)
    df["phone"].fillna("0000000000", inplace=True)
    
    # Remove duplicates
    df.drop_duplicates(subset=["customer_id"], keep="first", inplace=True)
    
    # Validate data ranges
    df = df[(df["age"] >= 18) & (df["age"] <= 100)]
    df = df[df["income"] > 0]
    
    output_path = "/tmp/airflow_dq_processing/cleaned_customers.parquet"
    df.to_parquet(output_path, index=False)
    
    return output_path


@task(retries=1, retry_delay_seconds=300)
def calculate_quality_score(cleaned_data_path: str) -> Dict[str, float]:
    """Compute completeness, validity, and consistency scores for the cleaned data."""
    df = pd.read_parquet(cleaned_data_path)
    
    total_records = len(df)
    
    # Completeness score (percentage of non-null values)
    completeness_scores = {}
    for col in df.columns:
        non_null_count = df[col].notna().sum()
        completeness_scores[col] = non_null_count / total_records
    
    overall_completeness = sum(completeness_scores.values()) / len(completeness_scores)
    
    # Validity score (check for valid formats and ranges)
    validity_score = 1.0
    # Check email format
    invalid_emails = ~df["email"].str.contains(r"^[a-zA-Z0-9._%+-]+@[a-zA-Z0-9.-]+\.[a-zA-Z]{2,}$", regex=True, na=False)
    validity_score -= (invalid_emails.sum() / total_records) * 0.3
    
    # Check phone format (10 digits)
    invalid_phones = ~df["phone"].str.match(r"^\d{10}$", na=False)
    validity_score -= (invalid_phones.sum() / total_records) * 0.3
    
    # Check age range
    invalid_ages = (df["age"] < 18) | (df["age"] > 100)
    validity_score -= (invalid_ages.sum() / total_records) * 0.2
    
    # Check income positivity
    invalid_income = df["income"] <= 0
    validity_score -= (invalid_income.sum() / total_records) * 0.2
    
    validity_score = max(0, validity_score)
    
    # Consistency score (check logical relationships)
    consistency_score = 1.0
    # Registration date should be before last purchase date
    inconsistent_dates = df["registration_date"] > df["last_purchase_date"]
    consistency_score -= (inconsistent_dates.sum() / total_records) * 0.5
    
    # Total purchases should correlate with registration date
    recent_customers = df["registration_date"] > pd.Timestamp("2023-01-01")
    high_purchases_recent = df.loc[recent_customers, "total_purchases"] > 50
    consistency_score -= (high_purchases_recent.sum() / total_records) * 0.5
    
    consistency_score = max(0, consistency_score)
    
    dq_scores = {
        "completeness_score": overall_completeness,
        "validity_score": validity_score,
        "consistency_score": consistency_score,
        "overall_dq_score": (overall_completeness + validity_score + consistency_score) / 3,
        "column_completeness": completeness_scores,
        "score_timestamp": datetime.now().isoformat()
    }
    
    return dq_scores


@task(retries=1, retry_delay_seconds=300)
def feature_engineering(cleaned_data_path: str) -> str:
    """Derive additional customer features from the cleaned data."""
    df = pd.read_parquet(cleaned_data_path)
    
    # Calculate customer lifetime in days
    df["customer_lifetime_days"] = (datetime.now() - df["registration_date"]).dt.days
    
    # Calculate days since last purchase
    df["days_since_last_purchase"] = (datetime.now() - df["last_purchase_date"]).dt.days
    
    # Create age groups
    df["age_group"] = pd.cut(df["age"], bins=[18, 30, 45, 60, 100], labels=["Young", "Adult", "Middle", "Senior"])
    
    # Create income segments
    df["income_segment"] = pd.qcut(df["income"], q=4, labels=["Low", "Medium", "High", "Very High"])
    
    # Calculate purchase frequency
    df["purchase_frequency"] = df["total_purchases"] / (df["customer_lifetime_days"] / 365)
    
    # Calculate average time between purchases
    df["avg_days_between_purchases"] = df["customer_lifetime_days"] / df["total_purchases"]
    
    # Create engagement score
    df["engagement_score"] = (
        (df["total_purchases"] * 0.3) +
        (df["avg_purchase_value"] / 100 * 0.3) +
        (df["purchase_frequency"] * 0.2) +
        ((365 - df["days_since_last_purchase"]) / 365 * 0.2)
    )
    
    # Create risk flag (customers with no recent activity)
    df["risk_flag"] = df["days_since_last_purchase"] > 180
    
    output_path = "/tmp/airflow_dq_processing/final_customers.parquet"
    df.to_parquet(output_path, index=False)
    
    return output_path


@task(retries=1, retry_delay_seconds=300)
def save_and_report(dq_scores: Dict[str, Any], final_data_path: str) -> Dict[str, str]:
    """Save final outputs and produce a data-quality report."""
    # Read final data
    df = pd.read_parquet(final_data_path)
    
    # Save CSV export
    timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
    csv_path = f"/tmp/airflow_dq_processing/cleaned_customers_{timestamp}.csv"
    df.to_csv(csv_path, index=False)
    
    # Create quality report
    report = {
        "report_metadata": {
            "generated_at": datetime.now().isoformat(),
            "pipeline_id": "customer_data_quality_scoring_dag",
            "pipeline_name": "customer_dq_scoring_pipeline",
            "total_records_processed": len(df)
        },
        "data_quality_scores": dq_scores,
        "data_summary": {
            "columns": list(df.columns),
            "data_types": df.dtypes.to_dict(),
            "null_counts": df.isnull().sum().to_dict(),
            "feature_engineering_applied": True
        },
        "output_files": {
            "final_parquet": final_data_path,
            "csv_export": csv_path
        }
    }
    
    # Save quality report
    report_path = f"/tmp/airflow_dq_processing/dq_report_{timestamp}.json"
    with open(report_path, "w") as f:
        json.dump(report, f, indent=2, default=str)
    
    print(f"Quality report saved to: {report_path}")
    print(f"CSV export saved to: {csv_path}")
    print(f"Overall DQ Score: {dq_scores['overall_dq_score']:.2%}")
    
    return {
        "report_path": report_path,
        "csv_path": csv_path
    }


@flow(name="customer_dq_scoring_pipeline")
def customer_data_quality_scoring_flow(num_rows: int = 3500):
    """Customer Data Quality Scoring Pipeline.
    
    # Note: For production deployment, configure scheduling through Prefect deployment
    # using the Prefect UI or CLI with appropriate cron or interval-based schedules.
    """
    # Ensure processing directory exists
    os.makedirs("/tmp/airflow_dq_processing", exist_ok=True)
    
    # Generate synthetic data (entry point)
    raw_data_path = generate_synthetic_data(num_rows)
    
    # Explore raw data (exploratory branch - runs in parallel with cleaning)
    explore_future = explore_raw_data.submit(raw_data_path)
    
    # Clean data
    cleaned_data_path = clean_data(raw_data_path)
    
    # Fan-out: Calculate quality score and feature engineering in parallel
    quality_score_future = calculate_quality_score.submit(cleaned_data_path)
    feature_engineering_future = feature_engineering.submit(cleaned_data_path)
    
    # Fan-in: Wait for both parallel tasks to complete
    dq_scores = quality_score_future.result()
    final_data_path = feature_engineering_future.result()
    
    # Save and report (final step)
    output_paths = save_and_report(dq_scores, final_data_path)
    
    # Wait for exploration to complete (optional, for observability)
    explore_future.result()
    
    return output_paths


if __name__ == "__main__":
    customer_data_quality_scoring_flow()