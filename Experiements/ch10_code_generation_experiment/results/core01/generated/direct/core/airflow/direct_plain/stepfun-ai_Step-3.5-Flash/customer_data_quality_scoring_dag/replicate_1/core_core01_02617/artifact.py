from datetime import timedelta
from pathlib import Path
import json
import pandas as pd
import numpy as np
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.utils.dates import days_ago

# Configuration
PROCESSING_DIR = Path("/tmp/airflow_dq_processing")
RAW_DATA_PATH = PROCESSING_DIR / "raw_customers.parquet"
CLEANED_DATA_PATH = PROCESSING_DIR / "cleaned_customers.parquet"
FINAL_DATA_PATH = PROCESSING_DIR / "final_customers.parquet"

# Default arguments
default_args = {
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
}

# DAG definition
with DAG(
    dag_id="customer_data_quality_scoring_dag",
    default_args=default_args,
    description="Generate synthetic customer data, clean it, compute data-quality scores, engineer features, and save final outputs plus a quality report.",
    schedule_interval=None,
    catchup=False,
    start_date=days_ago(1),
    tags=["data_quality", "batch"],
) as dag:

    def generate_synthetic_data(**context):
        """Generate synthetic customer records and save as parquet."""
        PROCESSING_DIR.mkdir(parents=True, exist_ok=True)
        np.random.seed(42)
        num_rows = 3500
        data = {
            "customer_id": np.arange(1000, 1000 + num_rows),
            "name": [f"Customer_{i}" for i in range(num_rows)],
            "email": [f"customer_{i}@example.com" for i in range(num_rows)],
            "age": np.random.randint(18, 80, num_rows),
            "signup_date": pd.date_range("2020-01-01", periods=num_rows, freq="D"),
            "purchase_amount": np.random.uniform(10.0, 1000.0, num_rows).round(2),
            "country": np.random.choice(["US", "UK", "CA", "AU"], num_rows),
        }
        df = pd.DataFrame(data)
        # Introduce some missing values and inconsistencies
        df.loc[np.random.choice(num_rows, 50, replace=False), "email"] = None
        df.loc[np.random.choice(num_rows, 30, replace=False), "age"] = np.nan
        df.loc[np.random.choice(num_rows, 20, replace=False), "country"] = None
        df.to_parquet(RAW_DATA_PATH, index=False)
        return f"Generated {num_rows} records to {RAW_DATA_PATH}"

    def explore_raw_data(**context):
        """Perform exploratory analysis on the raw customer data."""
        if not RAW_DATA_PATH.exists():
            raise FileNotFoundError(f"Raw data not found at {RAW_DATA_PATH}")
        df = pd.read_parquet(RAW_DATA_PATH)
        # Basic exploration: print shape, dtypes, missing values
        print("Raw Data Exploration:")
        print(f"Shape: {df.shape}")
        print("Data Types:")
        print(df.dtypes)
        print("Missing Values:")
        print(df.isnull().sum())
        print("Summary Statistics:")
        print(df.describe(include="all"))
        return "Exploration complete"

    def clean_data(**context):
        """Clean and standardize the raw customer dataset."""
        if not RAW_DATA_PATH.exists():
            raise FileNotFoundError(f"Raw data not found at {RAW_DATA_PATH}")
        df = pd.read_parquet(RAW_DATA_PATH)
        # Clean email: lower case, fill missing with placeholder
        df["email"] = df["email"].str.lower().fillna("unknown@example.com")
        # Clean age: fill missing with median, ensure integer
        age_median = df["age"].median()
        df["age"] = df["age"].fillna(age_median).astype(int)
        # Clean country: fill missing with 'Unknown', strip whitespace
        df["country"] = df["country"].fillna("Unknown").str.strip()
        # Standardize signup_date to date only
        df["signup_date"] = pd.to_datetime(df["signup_date"]).dt.date
        # Ensure purchase_amount is non-negative
        df["purchase_amount"] = df["purchase_amount"].clip(lower=0)
        df.to_parquet(CLEANED_DATA_PATH, index=False)
        return f"Cleaned data saved to {CLEANED_DATA_PATH}"

    def calculate_quality_score(**context):
        """Compute completeness, validity, and consistency scores for the cleaned data."""
        if not CLEANED_DATA_PATH.exists():
            raise FileNotFoundError(f"Cleaned data not found at {CLEANED_DATA_PATH}")
        df = pd.read_parquet(CLEANED_DATA_PATH)
        total_cells = df.size
        # Completeness: ratio of non-missing cells
        non_missing = df.count().sum()
        completeness = non_missing / total_cells
        # Validity: check email format, age range, country in allowed list
        valid_email = df["email"].str.match(r"^[^@]+@[^@]+\.[^@]+$", na=False).mean()
        valid_age = df["age"].between(0, 120).mean()
        allowed_countries = {"US", "UK", "CA", "AU", "Unknown"}
        valid_country = df["country"].isin(allowed_countries).mean()
        validity = np.mean([valid_email, valid_age, valid_country])
        # Consistency: check for duplicate customer_ids, negative purchase amounts
        unique_ids = df["customer_id"].is_unique
        no_negative = (df["purchase_amount"] >= 0).all()
        consistency = float(unique_ids and no_negative)
        scores = {
            "completeness": round(completeness, 4),
            "validity": round(validity, 4),
            "consistency": round(consistency, 4),
            "overall": round(np.mean([completeness, validity, consistency]), 4),
        }
        # Push scores to XCom
        return scores

    def feature_engineering(**context):
        """Derive additional customer features from the cleaned data."""
        if not CLEANED_DATA_PATH.exists():
            raise FileNotFoundError(f"Cleaned data not found at {CLEANED_DATA_PATH}")
        df = pd.read_parquet(CLEANED_DATA_PATH)
        # Feature: days since signup
        today = pd.Timestamp.now().normalize()
        df["signup_date"] = pd.to_datetime(df["signup_date"])
        df["days_since_signup"] = (today - df["signup_date"]).dt.days
        # Feature: purchase amount bin
        bins = [0, 100, 500, 1000, np.inf]
        labels = ["low", "medium", "high", "very_high"]
        df["purchase_bin"] = pd.cut(df["purchase_amount"], bins=bins, labels=labels)
        # Feature: is_vip (age > 60 and purchase amount > 500)
        df["is_vip"] = (df["age"] > 60) & (df["purchase_amount"] > 500)
        # Feature: email domain
        df["email_domain"] = df["email"].str.split("@").str[1]
        df.to_parquet(FINAL_DATA_PATH, index=False)
        return f"Final data with features saved to {FINAL_DATA_PATH}"

    def save_and_report(**context):
        """Save final outputs and produce a data-quality report."""
        ti = context["ti"]
        # Pull quality scores from calculate_quality_score
        dq_scores = ti.xcom_pull(task_ids="calculate_quality_score")
        if dq_scores is None:
            raise ValueError("No quality scores found from calculate_quality_score")
        # Load cleaned data for CSV export
        if not CLEANED_DATA_PATH.exists():
            raise FileNotFoundError(f"Cleaned data not found at {CLEANED_DATA_PATH}")
        cleaned_df = pd.read_parquet(CLEANED_DATA_PATH)
        # Load final data for report metadata
        if not FINAL_DATA_PATH.exists():
            raise FileNotFoundError(f"Final data not found at {FINAL_DATA_PATH}")
        final_df = pd.read_parquet(FINAL_DATA_PATH)
        # Save cleaned data as CSV with timestamp
        timestamp = pd.Timestamp.now().strftime("%Y%m%d_%H%M%S")
        csv_path = PROCESSING_DIR / f"cleaned_customers_{timestamp}.csv"
        cleaned_df.to_csv(csv_path, index=False)
        # Create quality report
        report = {
            "generated_at": pd.Timestamp.now().isoformat(),
            "data_quality_scores": dq_scores,
            "cleaned_data": {
                "path": str(csv_path),
                "rows": len(cleaned_df),
                "columns": list(cleaned_df.columns),
            },
            "final_data": {
                "path": str(FINAL_DATA_PATH),
                "rows": len(final_df),
                "columns": list(final_df.columns),
            },
        }
        report_path = PROCESSING_DIR / f"dq_report_{timestamp}.json"
        with open(report_path, "w") as f:
            json.dump(report, f, indent=2)
        return f"Report saved to {report_path}"

    # Task definitions
    t1 = PythonOperator(
        task_id="generate_synthetic_data",
        python_callable=generate_synthetic_data,
    )

    t2 = PythonOperator(
        task_id="explore_raw_data",
        python_callable=explore_raw_data,
    )

    t3 = PythonOperator(
        task_id="clean_data",
        python_callable=clean_data,
    )

    t4 = PythonOperator(
        task_id="calculate_quality_score",
        python_callable=calculate_quality_score,
    )

    t5 = PythonOperator(
        task_id="feature_engineering",
        python_callable=feature_engineering,
    )

    t6 = PythonOperator(
        task_id="save_and_report",
        python_callable=save_and_report,
    )

    # Dependencies
    t1 >> [t2, t3]
    t3 >> [t4, t5]
    [t4, t5] >> t6