"""
Customer Data Quality Scoring Pipeline DAG

This DAG generates synthetic customer data, cleans it, computes data-quality scores,
engineers features, and saves final outputs with a quality report.
"""

import json
import os
from datetime import datetime, timedelta
from typing import Dict, Any

import pandas as pd
import pyarrow.parquet as pq
from airflow import DAG
from airflow.operators.python import PythonOperator

# Constants
PROCESSING_DIR = "/tmp/airflow_dq_processing"
RAW_CUSTOMERS_FILE = os.path.join(PROCESSING_DIR, "raw_customers.parquet")
CLEANED_CUSTOMERS_FILE = os.path.join(PROCESSING_DIR, "cleaned_customers.parquet")
FINAL_CUSTOMERS_FILE = os.path.join(PROCESSING_DIR, "final_customers.parquet")

# Default arguments
default_args = {
    "owner": "data_quality_team",
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
}


def ensure_directory_exists() -> None:
    """Ensure the processing directory exists."""
    os.makedirs(PROCESSING_DIR, exist_ok=True)


def generate_synthetic_data(**context) -> str:
    """
    Generate synthetic customer records and save to parquet file.
    
    Returns:
        Path to the generated raw customers parquet file.
    """
    ensure_directory_exists()
    
    num_rows = 3500
    
    # Generate synthetic customer data
    data = {
        "customer_id": [f"CUST_{i:06d}" for i in range(1, num_rows + 1)],
        "first_name": [f"FirstName{i}" for i in range(1, num_rows + 1)],
        "last_name": [f"LastName{i}" for i in range(1, num_rows + 1)],
        "email": [f"customer{i}@example.com" for i in range(1, num_rows + 1)],
        "phone": [f"+1-555-{i % 1000:03d}-{(i * 7) % 10000:04d}" for i in range(1, num_rows + 1)],
        "age": [(i % 80) + 18 for i in range(1, num_rows + 1)],
        "city": ["New York", "Los Angeles", "Chicago", "Houston", "Phoenix"] * (num_rows // 5 + 1),
        "state": ["NY", "CA", "IL", "TX", "AZ"] * (num_rows // 5 + 1),
        "registration_date": [
            datetime(2020 + (i % 4), (i % 12) + 1, (i % 28) + 1).strftime("%Y-%m-%d")
            for i in range(1, num_rows + 1)
        ],
        "total_purchases": [float((i * 17) % 10000) / 100 for i in range(1, num_rows + 1)],
        "is_active": [i % 10 != 0 for i in range(1, num_rows + 1)],
    }
    
    # Introduce some data quality issues for realistic cleaning
    import random
    random.seed(42)
    
    # Add some nulls
    for idx in random.sample(range(num_rows), num_rows // 20):
        data["phone"][idx] = None
    
    # Add some invalid emails
    for idx in random.sample(range(num_rows), num_rows // 25):
        data["email"][idx] = f"invalid_email_{idx}"
    
    df = pd.DataFrame(data)
    df.to_parquet(RAW_CUSTOMERS_FILE, index=False)
    
    print(f"Generated {num_rows} synthetic customer records to {RAW_CUSTOMERS_FILE}")
    return RAW_CUSTOMERS_FILE


def explore_raw_data(**context) -> None:
    """
    Perform exploratory analysis on the raw customer data.
    
    This is an observational step that logs statistics but does not produce artifacts.
    """
    if not os.path.exists(RAW_CUSTOMERS_FILE):
        raise FileNotFoundError(f"Raw customers file not found: {RAW_CUSTOMERS_FILE}")
    
    df = pd.read_parquet(RAW_CUSTOMERS_FILE)
    
    # Log exploratory statistics
    print("=" * 60)
    print("EXPLORATORY DATA ANALYSIS - RAW CUSTOMER DATA")
    print("=" * 60)
    print(f"Total records: {len(df)}")
    print(f"Total columns: {len(df.columns)}")
    print(f"\nColumn types:\n{df.dtypes}")
    print(f"\nMissing values per column:\n{df.isnull().sum()}")
    print(f"\nBasic statistics:\n{df.describe()}")
    print(f"\nSample records:\n{df.head(5)}")
    print("=" * 60)
    
    # Check for potential data quality issues
    issues = []
    if df["email"].str.contains("@").sum() < len(df):
        invalid_emails = len(df) - df["email"].str.contains("@").sum()
        issues.append(f"Invalid email addresses: {invalid_emails}")
    
    if df["phone"].isnull().sum() > 0:
        issues.append(f"Missing phone numbers: {df['phone'].isnull().sum()}")
    
    if issues:
        print("\nDetected data quality issues:")
        for issue in issues:
            print(f"  - {issue}")
    
    print("\nExploratory analysis complete.")


def clean_data(**context) -> str:
    """
    Clean and standardize the raw customer dataset.
    
    Returns:
        Path to the cleaned customers parquet file.
    """
    ensure_directory_exists()
    
    if not os.path.exists(RAW_CUSTOMERS_FILE):
        raise FileNotFoundError(f"Raw customers file not found: {RAW_CUSTOMERS_FILE}")
    
    df = pd.read_parquet(RAW_CUSTOMERS_FILE)
    original_count = len(df)
    
    # Clean email addresses - fix invalid ones
    df["email"] = df["email"].apply(
        lambda x: x if pd.notna(x) and "@" in str(x) else f"unknown_{hash(str(x)) % 10000}@unknown.com"
    )
    
    # Clean phone numbers - standardize format
    def standardize_phone(phone):
        if pd.isna(phone):
            return None
        # Remove non-numeric characters and format
        digits = "".join(filter(str.isdigit, str(phone)))
        if len(digits) >= 10:
            return f"+1-{digits[-10:-7]}-{digits[-7:-4]}-{digits[-4:]}"
        return None
    
    df["phone"] = df["phone"].apply(standardize_phone)
    
    # Standardize state codes to uppercase
    df["state"] = df["state"].str.upper()
    
    # Standardize city names to title case
    df["city"] = df["city"].str.title()
    
    # Convert registration_date to proper datetime
    df["registration_date"] = pd.to_datetime(df["registration_date"], errors="coerce")
    
    # Ensure age is within reasonable bounds
    df["age"] = df["age"].clip(lower=18, upper=120)
    
    # Round total_purchases to 2 decimal places
    df["total_purchases"] = df["total_purchases"].round(2)
    
    # Add data cleaning metadata
    df["cleaned_timestamp"] = datetime.now().isoformat()
    
    df.to_parquet(CLEANED_CUSTOMERS_FILE, index=False)
    
    print(f"Cleaned {original_count} customer records")
    print(f"Saved cleaned data to {CLEANED_CUSTOMERS_FILE}")
    
    return CLEANED_CUSTOMERS_FILE


def calculate_quality_score(**context) -> Dict[str, Any]:
    """
    Compute completeness, validity, and consistency scores for the cleaned data.
    
    Returns:
        Dictionary containing data quality scores.
    """
    if not os.path.exists(CLEANED_CUSTOMERS_FILE):
        raise FileNotFoundError(f"Cleaned customers file not found: {CLEANED_CUSTOMERS_FILE}")
    
    df = pd.read_parquet(CLEANED_CUSTOMERS_FILE)
    total_records = len(df)
    
    # Completeness score (percentage of non-null values)
    completeness_scores = {}
    for col in df.columns:
        non_null_ratio = df[col].notna().sum() / total_records
        completeness_scores[col] = round(non_null_ratio * 100, 2)
    
    overall_completeness = round(sum(completeness_scores.values()) / len(completeness_scores), 2)
    
    # Validity score (percentage of valid values)
    validity_scores = {}
    
    # Email validity (contains @)
    valid_emails = df["email"].str.contains("@").sum()
    validity_scores["email"] = round((valid_emails / total_records) * 100, 2)
    
    # Age validity (between 18 and 120)
    valid_ages = ((df["age"] >= 18) & (df["age"] <= 120)).sum()
    validity_scores["age"] = round((valid_ages / total_records) * 100, 2)
    
    # Date validity (valid datetime)
    valid_dates = df["registration_date"].notna().sum()
    validity_scores["registration_date"] = round((valid_dates / total_records) * 100, 2)
    
    overall_validity = round(sum(validity_scores.values()) / len(validity_scores), 2)
    
    # Consistency score (data format consistency)
    consistency_scores = {}
    
    # State code consistency (all 2-letter uppercase)
    consistent_states = df["state"].str.match(r"^[A-Z]{2}$").sum()
    consistency_scores["state"] = round((consistent_states / total_records) * 100, 2)
    
    # Phone format consistency
    consistent_phones = df["phone"].str.match(r"^\+1-\d{3}-\d{3}-\d{4}$", na=False).sum()
    consistency_scores["phone"] = round((consistent_phones / total_records) * 100, 2)
    
    overall_consistency = round(sum(consistency_scores.values()) / len(consistency_scores), 2)
    
    # Overall DQ score
    overall_score = round((overall_completeness + overall_validity + overall_consistency) / 3, 2)
    
    dq_scores = {
        "timestamp": datetime.now().isoformat(),
        "total_records": total_records,
        "completeness": {
            "overall": overall_completeness,
            "by_column": completeness_scores,
        },
        "validity": {
            "overall": overall_validity,
            "by_metric": validity_scores,
        },
        "consistency": {
            "overall": overall_consistency,
            "by_metric": consistency_scores,
        },
        "overall_score": overall_score,
    }
    
    # Push scores to XCom for downstream tasks
    context["ti"].xcom_push(key="dq_scores", value=dq_scores)
    
    print(f"Data Quality Scores:")
    print(f"  Completeness: {overall_completeness}%")
    print(f"  Validity: {overall_validity}%")
    print(f"  Consistency: {overall_consistency}%")
    print(f"  Overall Score: {overall_score}%")
    
    return dq_scores


def feature_engineering(**context) -> str:
    """
    Derive additional customer features from the cleaned data.
    
    Returns:
        Path to the final customers parquet file.
    """
    ensure_directory_exists()
    
    if not os.path.exists(CLEANED_CUSTOMERS_FILE):
        raise FileNotFoundError(f"Cleaned customers file not found: {CLEANED_CUSTOMERS_FILE}")
    
    df = pd.read_parquet(CLEANED_CUSTOMERS_FILE)
    
    # Feature: Customer tenure in days
    current_date = datetime.now()
    df["tenure_days"] = (current_date - df["registration_date"]).dt.days
    
    # Feature: Customer segment based on purchases
    def segment_customer(purchases):
        if purchases < 50:
            return "Low"
        elif purchases < 200:
            return "Medium"
        else:
            return "High"
    
    df["customer_segment"] = df["total_purchases"].apply(segment_customer)
    
    # Feature: Age group
    def age_group(age):
        if age < 30:
            return "Young"
        elif age < 50:
            return "Middle"
        else:
            return "Senior"
    
    df["age_group"] = df["age"].apply(age_group)
    
    # Feature: Purchase frequency category
    df["purchase_category"] = pd.cut(
        df["total_purchases"],
        bins=[0, 25, 75, 200, float("inf")],
        labels=["Bronze", "Silver", "Gold", "Platinum"],
    ).astype(str)
    
    # Feature: Full name
    df["full_name"] = df["first_name"] + " " + df["last_name"]
    
    # Feature: Region (based on state)
    northeast = ["NY", "MA", "PA", "NJ", "CT"]
    west = ["CA", "AZ", "NV", "WA", "OR"]
    south = ["TX", "FL", "GA", "NC", "VA"]
    midwest = ["IL", "OH", "MI", "IN", "WI"]
    
    def get_region(state):
        if state in northeast:
            return "Northeast"
        elif state in west:
            return "West"
        elif state in south:
            return "South"
        elif state in midwest:
            return "Midwest"
        else:
            return "Other"
    
    df["region"] = df["state"].apply(get_region)
    
    # Feature: Engagement score (composite)
    df["engagement_score"] = (
        (df["is_active"].astype(int) * 30) +
        (df["tenure_days"] / 365 * 20).clip(0, 20) +
        (df["total_purchases"] / df["total_purchases"].max() * 50)
    ).round(2)
    
    # Add feature engineering timestamp
    df["feature_engineered_timestamp"] = datetime.now().isoformat()
    
    df.to_parquet(FINAL_CUSTOMERS_FILE, index=False)
    
    print(f"Feature engineering complete. Added {len(df.columns) - len(pd.read_parquet(CLEANED_CUSTOMERS_FILE).columns))} new features.")
    print(f"Saved final data to {FINAL_CUSTOMERS_FILE}")
    
    return FINAL_CUSTOMERS_FILE


def save_and_report(**context) -> None:
    """
    Save final outputs and produce a data-quality report.
    
    Generates CSV export and JSON quality report.
    """
    ensure_directory_exists()
    
    # Get DQ scores from XCom
    dq_scores = context["ti"].xcom_pull(task_ids="calculate_quality_score", key="dq_scores")
    if dq_scores is None:
        raise ValueError("Could not retrieve DQ scores from upstream task")
    
    # Verify final customers file exists
    if not os.path.exists(FINAL_CUSTOMERS_FILE):
        raise FileNotFoundError(f"Final customers file not found: {FINAL_CUSTOMERS_FILE}")
    
    # Load final data
    df_final = pd.read_parquet(FINAL_CUSTOMERS_FILE)
    
    # Generate timestamp for filenames
    timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
    
    # Save CSV export
    csv_filename = f"cleaned_customers_{timestamp}.csv"
    csv_path = os.path.join(PROCESSING_DIR, csv_filename)
    df_final.to_csv(csv_path, index=False)
    print(f"Saved CSV export to {csv_path}")
    
    # Generate comprehensive DQ report
    report = {
        "report_metadata": {
            "generated_at": datetime.now().isoformat(),
            "pipeline_run_id": context["run_id"],
            "dag_id": context["dag"].dag_id,
            "execution_date": context["execution_date"].isoformat(),
        },
        "data_quality_scores": dq_scores,
        "data_summary": {
            "total_records": len(df_final),
            "total_columns": len(df_final.columns),
            "columns": list(df_final.columns),
            "memory_usage_mb": round(df_final.memory_usage(deep=True).sum() / (1024 * 1024), 2),
        },
        "feature_summary": {
            "customer_segments": df_final["customer_segment"].value_counts().to_dict(),
            "age_groups": df_final["age_group"].value_counts().to_dict(),
            "purchase_categories": df_final["purchase_category"].value_counts().to_dict(),
            "regions": df_final["region"].value_counts().to_dict(),
            "active_customers": int(df_final["is_active"].sum()),
            "inactive_customers": int((~df_final["is_active"]).sum()),
        },
        "statistics": {
            "avg_tenure_days": float(df_final["tenure_days"].mean()),
            "avg_total_purchases": float(df_final["total_purchases"].mean()),
            "avg_engagement_score": float(df_final["engagement_score"].mean()),
        },
    }
    
    # Save DQ report
    report_filename = f"dq_report_{timestamp}.json"
    report_path = os.path.join(PROCESSING_DIR, report_filename)
    with open(report_path, "w") as f:
        json.dump(report, f, indent=2, default=str)
    print(f"Saved DQ report to {report_path}")
    
    # Print summary
    print("\n" + "=" * 60)
    print("PIPELINE EXECUTION SUMMARY")
    print("=" * 60)
    print(f"Total records processed: {len(df_final)}")
    print(f"Overall DQ Score: {dq_scores['overall_score']}%")
    print(f"CSV export: {csv_path}")
    print(f"DQ Report: {report_path}")
    print("=" * 60)


# Define the DAG
with DAG(
    dag_id="customer_data_quality_scoring_dag",
    description="Generate synthetic customer data, clean it, compute data-quality scores, engineer features, and save final outputs plus a quality report.",
    default_args=default_args,
    schedule_interval=None,
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=["data_quality", "customer", "batch"],
) as dag:
    
    # Task definitions
    generate_synthetic_data_task = PythonOperator(
        task_id="generate_synthetic_data",
        python_callable=generate_synthetic_data,
    )
    
    explore_raw_data_task = PythonOperator(
        task_id="explore_raw_data",
        python_callable=explore_raw_data,
    )
    
    clean_data_task = PythonOperator(
        task_id="clean_data",
        python_callable=clean_data,
    )
    
    calculate_quality_score_task = PythonOperator(
        task_id="calculate_quality_score",
        python_callable=calculate_quality_score,
    )
    
    feature_engineering_task = PythonOperator(
        task_id="feature_engineering",
        python_callable=feature_engineering,
    )
    
    save_and_report_task = PythonOperator(
        task_id="save_and_report",
        python_callable=save_and_report,
    )
    
    # Define dependencies
    # Fan-out from generate_synthetic_data to explore_raw_data and clean_data
    generate_synthetic_data_task >> [explore_raw_data_task, clean_data_task]
    
    # Fan-out from clean_data to calculate_quality_score and feature_engineering
    clean_data_task >> [calculate_quality_score_task, feature_engineering_task]
    
    # Fan-in to save_and_report from calculate_quality_score and feature_engineering
    [calculate_quality_score_task, feature_engineering_task] >> save_and_report_task