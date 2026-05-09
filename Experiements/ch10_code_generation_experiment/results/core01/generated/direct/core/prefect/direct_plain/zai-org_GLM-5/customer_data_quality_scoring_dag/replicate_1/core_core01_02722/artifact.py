"""
Customer Data Quality Scoring Pipeline
Pipeline ID: customer_data_quality_scoring_dag
Name: customer_dq_scoring_pipeline
Topology: fan_out_fan_in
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

    data = {
        "customer_id": range(1, num_rows + 1),
        "first_name": [f"Customer_{i}" for i in range(1, num_rows + 1)],
        "last_name": [f"LastName_{i}" for i in range(1, num_rows + 1)],
        "email": [f"customer{i}@example.com" for i in range(1, num_rows + 1)],
        "phone": [
            f"555-{np.random.randint(100, 999)}-{np.random.randint(1000, 9999)}"
            for _ in range(num_rows)
        ],
        "age": np.random.randint(18, 80, num_rows),
        "registration_date": pd.date_range(
            start="2020-01-01", periods=num_rows, freq="D"
        ),
        "total_purchases": np.random.randint(0, 1000, num_rows),
        "city": np.random.choice(
            ["New York", "Los Angeles", "Chicago", "Houston", "Phoenix"], num_rows
        ),
        "state": np.random.choice(["NY", "CA", "IL", "TX", "AZ"], num_rows),
    }

    null_indices = np.random.choice(num_rows, size=int(num_rows * 0.05), replace=False)

    df = pd.DataFrame(data)
    df.loc[null_indices, "email"] = None
    df.loc[null_indices[: len(null_indices) // 2], "phone"] = None

    df.to_parquet(RAW_CUSTOMERS_FILE, index=False)
    print(f"Generated {num_rows} synthetic customer records to {RAW_CUSTOMERS_FILE}")

    return RAW_CUSTOMERS_FILE


@task(retries=1, retry_delay_seconds=300)
def explore_raw_data(raw_file_path: Path) -> dict:
    """Perform exploratory analysis on the raw customer data."""
    df = pd.read_parquet(raw_file_path)

    exploration_results = {
        "row_count": len(df),
        "column_count": len(df.columns),
        "columns": list(df.columns),
        "null_counts": df.isnull().sum().to_dict(),
        "dtypes": {col: str(dtype) for col, dtype in df.dtypes.items()},
        "numeric_summary": (
            df.describe().to_dict()
            if len(df.select_dtypes(include=[np.number]).columns) > 0
            else {}
        ),
    }

    print("Exploration Results:")
    print(f"  - Total rows: {exploration_results['row_count']}")
    print(f"  - Total columns: {exploration_results['column_count']}")
    print(f"  - Null counts: {exploration_results['null_counts']}")

    return exploration_results


@task(retries=1, retry_delay_seconds=300)
def clean_data(raw_file_path: Path) -> Path:
    """Clean and standardize the raw customer dataset."""
    df = pd.read_parquet(raw_file_path)

    df.columns = df.columns.str.lower().str.replace(" ", "_")

    df = df.drop_duplicates(subset=["customer_id"], keep="first")

    df["email"] = df["email"].fillna("unknown@example.com")
    df["phone"] = df["phone"].fillna("555-000-0000")

    df["phone"] = df["phone"].str.replace(r"[^\d-]", "", regex=True)

    df["email"] = df["email"].str.lower().str.strip()

    df["age"] = df["age"].clip(lower=18, upper=120)

    df["city"] = df["city"].str.title()
    df["state"] = df["state"].str.upper()

    df["registration_date"] = pd.to_datetime(df["registration_date"])

    df.to_parquet(CLEANED_CUSTOMERS_FILE, index=False)
    print(f"Cleaned data saved to {CLEANED_CUSTOMERS_FILE}")

    return CLEANED_CUSTOMERS_FILE


@task(retries=1, retry_delay_seconds=300)
def calculate_quality_score(cleaned_file_path: Path) -> dict:
    """Compute completeness, validity, and consistency scores for the cleaned data."""
    df = pd.read_parquet(cleaned_file_path)

    total_cells = df.size
    total_rows = len(df)

    non_null_cells = df.notna().sum().sum()
    completeness_score = non_null_cells / total_cells

    valid_emails = df["email"].str.match(
        r"^[a-zA-Z0-9_.+-]+@[a-zA-Z0-9-]+\.[a-zA-Z0-9-.]+$"
    ).sum()
    valid_phones = df["phone"].str.match(r"^\d{3}-\d{3}-\d{4}$").sum()
    valid_ages = ((df["age"] >= 18) & (df["age"] <= 120)).sum()

    validity_score = (valid_emails + valid_phones + valid_ages) / (total_rows * 3)

    unique_ids = df["customer_id"].is_unique
    consistency_score = 1.0 if unique_ids else 0.5

    overall_score = (completeness_score + validity_score + consistency_score) / 3

    dq_scores = {
        "completeness_score": round(completeness_score, 4),
        "validity_score": round(validity_score, 4),
        "consistency_score": round(consistency_score, 4),
        "overall_quality_score": round(overall_score, 4),
        "total_records": total_rows,
        "timestamp": datetime.now().isoformat(),
    }

    print(f"Data Quality Scores: {dq_scores}")

    return dq_scores


@task(retries=1, retry_delay_seconds=300)
def feature_engineering(cleaned_file_path: Path) -> Path:
    """Derive additional customer features from the cleaned data."""
    df = pd.read_parquet(cleaned_file_path)

    df["age_group"] = pd.cut(
        df["age"],
        bins=[0, 25, 35, 50, 65, 120],
        labels=["18-25", "26-35", "36-50", "51-65", "65+"],
    )

    df["customer_tenure_days"] = (pd.Timestamp.now() - df["registration_date"]).dt.days

    df["purchase_category"] = pd.cut(
        df["total_purchases"],
        bins=[-1, 100, 500, 10000],
        labels=["low", "medium", "high"],
    )

    df["full_name"] = df["first_name"] + " " + df["last_name"]

    df["customer_value_score"] = (
        df["total_purchases"] * 0.5
        + df["customer_tenure_days"] * 0.1
        + df["age"] * 0.05
    )

    df.to_parquet(FINAL_CUSTOMERS_FILE, index=False)
    print(f"Feature-engineered data saved to {FINAL_CUSTOMERS_FILE}")

    return FINAL_CUSTOMERS_FILE


@task(retries=1, retry_delay_seconds=300)
def save_and_report(dq_scores: dict, final_file_path: Path) -> tuple:
    """Save final outputs and produce a data-quality report."""
    timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")

    df = pd.read_parquet(final_file_path)

    csv_file = PROCESSING_DIR / f"cleaned_customers_{timestamp}.csv"
    df.to_csv(csv_file, index=False)
    print(f"CSV export saved to {csv_file}")

    report = {
        "report_timestamp": datetime.now().isoformat(),
        "data_quality_scores": dq_scores,
        "record_count": len(df),
        "column_count": len(df.columns),
        "columns": list(df.columns),
        "feature_summary": {
            "age_groups_distribution": (
                df["age_group"].value_counts().to_dict()
                if "age_group" in df.columns
                else {}
            ),
            "purchase_categories_distribution": (
                df["purchase_category"].value_counts().to_dict()
                if "purchase_category" in df.columns
                else {}
            ),
        },
    }

    report_file = PROCESSING_DIR / f"dq_report_{timestamp}.json"
    with open(report_file, "w") as f:
        json.dump(report, f, indent=2, default=str)
    print(f"DQ report saved to {report_file}")

    return csv_file, report_file


@flow(name="customer_dq_scoring_pipeline")
def customer_dq_scoring_pipeline(num_rows: int = 3500) -> dict:
    """
    Customer Data Quality Scoring Pipeline.

    Generates synthetic customer data, cleans it, computes data-quality scores,
    engineers features, and saves final outputs plus a quality report.

    Topology: fan_out_fan_in with one exploratory side branch.
    """
    raw_file_path = generate_synthetic_data(num_rows=num_rows)

    explore_future = explore_raw_data.submit(raw_file_path)
    clean_future = clean_data.submit(raw_file_path)

    cleaned_file_path = clean_future.result()

    dq_scores_future = calculate_quality_score.submit(cleaned_file_path)
    final_file_future = feature_engineering.submit(cleaned_file_path)

    dq_scores = dq_scores_future.result()
    final_file_path = final_file_future.result()

    csv_file, report_file = save_and_report(dq_scores, final_file_path)

    explore_future.result()

    return {
        "raw_file": str(raw_file_path),
        "cleaned_file": str(cleaned_file_path),
        "final_file": str(final_file_path),
        "csv_export": str(csv_file),
        "dq_report": str(report_file),
    }


if __name__ == "__main__":
    # For deployment scheduling, consider using:
    # prefect deployment build customer_dq_scoring_pipeline:customer_dq_scoring_pipeline \
    #   --name "customer-dq-scoring" --cron "0 2 * * *" --apply
    result = customer_dq_scoring_pipeline()
    print(f"Pipeline completed: {result}")