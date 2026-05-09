import os
import json
import pandas as pd
import numpy as np
from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator

# Define constants
PROCESSING_DIR = "/tmp/airflow_dq_processing"
RAW_DATA_PATH = os.path.join(PROCESSING_DIR, "raw_customers.parquet")
CLEANED_DATA_PATH = os.path.join(PROCESSING_DIR, "cleaned_customers.parquet")
FINAL_DATA_PATH = os.path.join(PROCESSING_DIR, "final_customers.parquet")

# Default arguments
default_args = {
    "owner": "airflow",
    "depends_on_past": False,
    "start_date": datetime(2024, 1, 1),
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
}

# Create DAG
with DAG(
    dag_id="customer_data_quality_scoring_dag",
    dag_display_name="customer_dq_scoring_pipeline",
    default_args=default_args,
    schedule_interval=None,
    catchup=False,
    tags=["data_quality"],
) as dag:

    def ensure_processing_dir():
        """Ensure processing directory exists."""
        os.makedirs(PROCESSING_DIR, exist_ok=True)

    def generate_synthetic_data(**context):
        """Generate synthetic customer records."""
        ensure_processing_dir()
        
        # Generate synthetic data
        np.random.seed(42)
        num_rows = 3500
        
        data = {
            "customer_id": [f"CUST_{i:06d}" for i in range(1, num_rows + 1)],
            "first_name": [f"Name_{i}" for i in range(num_rows)],
            "last_name": [f"Surname_{i}" for i in range(num_rows)],
            "email": [f"user{i}@example.com" if i % 10 != 0 else None for i in range(num_rows)],
            "phone": [f"+1-555-{i:04d}" if i % 15 != 0 else None for i in range(num_rows)],
            "age": np.random.randint(18, 80, num_rows),
            "income": np.random.lognormal(10, 1, num_rows),
            "registration_date": pd.date_range("2020-01-01", periods=num_rows, freq="H"),
            "last_purchase_date": pd.date_range("2023-01-01", periods=num_rows, freq="D") + 
                                 pd.to_timedelta(np.random.randint(-365, 0, num_rows), unit="D"),
            "total_purchases": np.random.poisson(20, num_rows),
            "avg_purchase_value": np.random.exponential(100, num_rows),
            "loyalty_tier": np.random.choice(["Bronze", "Silver", "Gold", "Platinum"], num_rows, p=[0.4, 0.3, 0.2, 0.1]),
        }
        
        # Add some data quality issues
        for i in range(int(num_rows * 0.05)):  # 5% missing values
            col = np.random.choice(["age", "income", "total_purchases"])
            data[col][i] = None
        
        for i in range(int(num_rows * 0.03)):  # 3% invalid emails
            if data["email"][i]:
                data["email"][i] = "invalid_email"
        
        df = pd.DataFrame(data)
        df.to_parquet(RAW_DATA_PATH, index=False)
        print(f"Generated {len(df)} synthetic customer records")

    def explore_raw_data(**context):
        """Perform exploratory analysis on the raw customer data."""
        df = pd.read_parquet(RAW_DATA_PATH)
        
        print("=== Raw Data Exploration ===")
        print(f"Shape: {df.shape}")
        print(f"Columns: {list(df.columns)}")
        print("\nData types:")
        print(df.dtypes)
        print("\nMissing values:")
        print(df.isnull().sum())
        print("\nSample data:")
        print(df.head())
        print("\nBasic statistics:")
        print(df.describe())
        
        # Check for data quality issues
        print("\n=== Data Quality Issues ===")
        invalid_emails = df["email"].str.contains("@", na=False).sum() if "email" in df.columns else 0
        print(f"Valid emails: {invalid_emails}/{len(df)}")
        
        if "age" in df.columns:
            invalid_ages = ((df["age"] < 0) | (df["age"] > 120)).sum()
            print(f"Invalid ages: {invalid_ages}")

    def clean_data(**context):
        """Clean and standardize the raw customer dataset."""
        df = pd.read_parquet(RAW_DATA_PATH)
        
        print("=== Data Cleaning ===")
        original_shape = df.shape
        
        # Clean email addresses
        if "email" in df.columns:
            df["email"] = df["email"].str.lower().str.strip()
            # Mark invalid emails as None
            email_pattern = df["email"].str.contains(r"^[a-zA-Z0-9._%+-]+@[a-zA-Z0-9.-]+\.[a-zA-Z]{2,}$", na=False)
            df.loc[~email_pattern, "email"] = None
        
        # Clean phone numbers
        if "phone" in df.columns:
            df["phone"] = df["phone"].str.replace(r"[^\d+]", "", regex=True)
            # Remove invalid phone numbers
            df.loc[df["phone"].str.len() < 10, "phone"] = None
        
        # Handle age outliers
        if "age" in df.columns:
            df.loc[(df["age"] < 18) | (df["age"] > 100), "age"] = None
        
        # Handle negative income
        if "income" in df.columns:
            df.loc[df["income"] < 0, "income"] = None
        
        # Standardize loyalty tier
        if "loyalty_tier" in df.columns:
            df["loyalty_tier"] = df["loyalty_tier"].str.title()
        
        # Remove completely empty rows
        df = df.dropna(how="all")
        
        # Fill missing values where appropriate
        if "age" in df.columns:
            df["age"] = df["age"].fillna(df["age"].median())
        if "income" in df.columns:
            df["income"] = df["income"].fillna(df["income"].median())
        
        print(f"Cleaned data shape: {df.shape} (original: {original_shape})")
        print(f"Removed {original_shape[0] - df.shape[0]} rows")
        
        df.to_parquet(CLEANED_DATA_PATH, index=False)

    def calculate_quality_score(**context):
        """Compute completeness, validity, and consistency scores for the cleaned data."""
        df = pd.read_parquet(CLEANED_DATA_PATH)
        
        print("=== Calculating Data Quality Scores ===")
        
        # Completeness score
        completeness_scores = {}
        for col in df.columns:
            completeness = (df[col].notna().sum() / len(df)) * 100
            completeness_scores[col] = completeness
        
        overall_completeness = np.mean(list(completeness_scores.values()))
        
        # Validity score
        validity_scores = {}
        if "email" in df.columns:
            valid_emails = df["email"].str.contains(r"^[a-zA-Z0-9._%+-]+@[a-zA-Z0-9.-]+\.[a-zA-Z]{2,}$", na=False).sum()
            validity_scores["email"] = (valid_emails / len(df)) * 100
        
        if "age" in df.columns:
            valid_ages = ((df["age"] >= 18) & (df["age"] <= 100)).sum()
            validity_scores["age"] = (valid_ages / len(df)) * 100
        
        if "phone" in df.columns:
            valid_phones = df["phone"].str.len().fillna(0).ge(10).sum()
            validity_scores["phone"] = (valid_phones / len(df)) * 100
        
        overall_validity = np.mean(list(validity_scores.values())) if validity_scores else 100
        
        # Consistency score (check for duplicate customer IDs)
        if "customer_id" in df.columns:
            duplicate_ids = df["customer_id"].duplicated().sum()
            consistency_score = ((len(df) - duplicate_ids) / len(df)) * 100
        else:
            consistency_score = 100
        
        # Overall quality score
        overall_quality = (overall_completeness + overall_validity + consistency_score) / 3
        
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
            "overall_quality": overall_quality,
            "total_records": len(df),
            "timestamp": datetime.now().isoformat()
        }
        
        # Store scores in XCom for downstream tasks
        context["task_instance"].xcom_push(key="dq_scores", value=dq_scores)
        
        print(f"Overall Data Quality Score: {overall_quality:.2f}%")
        print(f"Completeness: {overall_completeness:.2f}%")
        print(f"Validity: {overall_validity:.2f}%")
        print(f"Consistency: {consistency_score:.2f}%")

    def feature_engineering(**context):
        """Derive additional customer features from the cleaned data."""
        df = pd.read_parquet(CLEANED_DATA_PATH)
        
        print("=== Feature Engineering ===")
        
        # Customer lifetime value
        if "total_purchases" in df.columns and "avg_purchase_value" in df.columns:
            df["customer_lifetime_value"] = df["total_purchases"] * df["avg_purchase_value"]
        
        # Age group
        if "age" in df.columns:
            bins = [0, 25, 35, 50, 65, 100]
            labels = ["Young", "Adult", "Middle", "Senior", "Elder"]
            df["age_group"] = pd.cut(df["age"], bins=bins, labels=labels, right=False)
        
        # Income tier
        if "income" in df.columns:
            df["income_tier"] = pd.qcut(df["income"], q=4, labels=["Low", "Medium", "High", "Very High"])
        
        # Customer tenure in days
        if "registration_date" in df.columns:
            df["customer_tenure_days"] = (datetime.now() - df["registration_date"]).dt.days
        
        # Purchase frequency (days between purchases)
        if "total_purchases" in df.columns and "registration_date" in df.columns:
            df["avg_days_between_purchases"] = df["customer_tenure_days"] / df["total_purchases"].replace(0, np.nan)
        
        # Loyalty score (composite)
        if "loyalty_tier" in df.columns:
            tier_scores = {"Bronze": 1, "Silver": 2, "Gold": 3, "Platinum": 4}
            df["loyalty_score"] = df["loyalty_tier"].map(tier_scores).fillna(1)
        
        # High value customer flag
        if "customer_lifetime_value" in df.columns:
            df["is_high_value"] = df["customer_lifetime_value"] > df["customer_lifetime_value"].quantile(0.8)
        
        print(f"Added {len(df.columns) - len(pd.read_parquet(CLEANED_DATA_PATH).columns)} new features")
        
        df.to_parquet(FINAL_DATA_PATH, index=False)

    def save_and_report(**context):
        """Save final outputs and produce a data-quality report."""
        # Get DQ scores from XCom
        dq_scores = context["task_instance"].xcom_pull(task_ids="calculate_quality_score", key="dq_scores")
        
        # Read final data
        df = pd.read_parquet(FINAL_DATA_PATH)
        
        print("=== Saving Outputs ===")
        
        # Save cleaned data as CSV
        timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
        csv_path = os.path.join(PROCESSING_DIR, f"cleaned_customers_{timestamp}.csv")
        df.to_csv(csv_path, index=False)
        print(f"Saved CSV to: {csv_path}")
        
        # Create and save quality report
        report = {
            "pipeline_info": {
                "pipeline_id": "customer_data_quality_scoring_dag",
                "execution_time": datetime.now().isoformat(),
                "total_records_processed": len(df)
            },
            "data_quality_scores": dq_scores,
            "data_summary": {
                "columns": list(df.columns),
                "data_types": df.dtypes.to_dict(),
                "shape": df.shape,
                "memory_usage_mb": df.memory_usage(deep=True).sum() / 1024 / 1024
            },
            "feature_engineering": {
                "original_features": len(pd.read_parquet(CLEANED_DATA_PATH).columns),
                "final_features": len(df.columns),
                "new_features": list(set(df.columns) - set(pd.read_parquet(CLEANED_DATA_PATH).columns))
            }
        }
        
        report_path = os.path.join(PROCESSING_DIR, f"dq_report_{timestamp}.json")
        with open(report_path, "w") as f:
            json.dump(report, f, indent=2, default=str)
        print(f"Saved quality report to: {report_path}")
        
        print("\n=== Pipeline Summary ===")
        print(f"Processed {len(df)} customer records")
        print(f"Overall data quality score: {dq_scores['overall_quality']:.2f}%")
        print(f"Generated {len(report['feature_engineering']['new_features'])} new features")

    # Define tasks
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
    generate_synthetic_data_task >> [explore_raw_data_task, clean_data_task]
    clean_data_task >> [calculate_quality_score_task, feature_engineering_task]
    [calculate_quality_score_task, feature_engineering_task] >> save_and_report_task