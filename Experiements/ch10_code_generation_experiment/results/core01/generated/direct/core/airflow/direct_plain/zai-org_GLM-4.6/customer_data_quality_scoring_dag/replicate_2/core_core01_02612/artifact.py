import os
import json
import pandas as pd
import numpy as np
from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.utils.dates import days_ago

# Define constants
PROCESSING_DIR = "/tmp/airflow_dq_processing"
RAW_DATA_PATH = os.path.join(PROCESSING_DIR, "raw_customers.parquet")
CLEANED_DATA_PATH = os.path.join(PROCESSING_DIR, "cleaned_customers.parquet")
FINAL_DATA_PATH = os.path.join(PROCESSING_DIR, "final_customers.parquet")

# Default arguments
default_args = {
    "owner": "airflow",
    "depends_on_past": False,
    "start_date": days_ago(1),
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
    "email_on_failure": False,
    "email_on_retry": False,
}

# Create DAG
dag = DAG(
    dag_id="customer_data_quality_scoring_dag",
    dag_display_name="customer_dq_scoring_pipeline",
    default_args=default_args,
    schedule_interval=None,
    catchup=False,
    tags=["data_quality", "customer_data"],
    description="Generate synthetic customer data, clean it, compute data-quality scores, engineer features, and save final outputs plus a quality report",
)


def generate_synthetic_data(num_rows: int = 3500):
    """Generate synthetic customer records."""
    os.makedirs(PROCESSING_DIR, exist_ok=True)
    
    # Generate synthetic data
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
    }
    
    # Introduce some data quality issues
    df = pd.DataFrame(data)
    # Add some invalid emails
    df.loc[df.sample(frac=0.05).index, "email"] = "invalid_email"
    # Add some negative ages
    df.loc[df.sample(frac=0.02).index, "age"] = -abs(df.loc[df.sample(frac=0.02).index, "age"])
    # Add some very high incomes
    df.loc[df.sample(frac=0.03).index, "income"] = df.loc[df.sample(frac=0.03).index, "income"] * 10
    
    df.to_parquet(RAW_DATA_PATH, index=False)
    print(f"Generated {len(df)} synthetic customer records to {RAW_DATA_PATH}")


def explore_raw_data():
    """Perform exploratory analysis on the raw customer data."""
    if not os.path.exists(RAW_DATA_PATH):
        raise FileNotFoundError(f"Raw data file not found: {RAW_DATA_PATH}")
    
    df = pd.read_parquet(RAW_DATA_PATH)
    
    print("=== Raw Data Exploration ===")
    print(f"Shape: {df.shape}")
    print(f"Columns: {list(df.columns)}")
    print("\nData types:")
    print(df.dtypes)
    print("\nMissing values:")
    print(df.isnull().sum())
    print("\nBasic statistics:")
    print(df.describe())
    print("\nSample records:")
    print(df.head())


def clean_data():
    """Clean and standardize the raw customer dataset."""
    if not os.path.exists(RAW_DATA_PATH):
        raise FileNotFoundError(f"Raw data file not found: {RAW_DATA_PATH}")
    
    df = pd.read_parquet(RAW_DATA_PATH)
    
    print("=== Data Cleaning ===")
    print(f"Original shape: {df.shape}")
    
    # Clean email field
    df["email"] = df["email"].str.lower().str.strip()
    # Remove invalid emails (simple validation)
    email_pattern = r"^[a-zA-Z0-9._%+-]+@[a-zA-Z0-9.-]+\.[a-zA-Z]{2,}$"
    df.loc[~df["email"].str.match(email_pattern, na=False), "email"] = None
    
    # Clean phone field
    df["phone"] = df["phone"].str.replace(r"[^\d]", "", regex=True)
    df.loc[df["phone"].str.len() != 10, "phone"] = None
    
    # Fix negative ages
    df.loc[df["age"] < 0, "age"] = df.loc[df["age"] < 0, "age"].abs()
    
    # Cap extreme incomes (remove outliers beyond 3 std)
    income_mean = df["income"].mean()
    income_std = df["income"].std()
    df.loc[df["income"] > income_mean + 3 * income_std, "income"] = income_mean + 3 * income_std
    
    # Standardize state abbreviations
    df["state"] = df["state"].str.upper().str.strip()
    
    # Remove duplicates
    df = df.drop_duplicates(subset=["customer_id"], keep="first")
    
    print(f"Cleaned shape: {df.shape}")
    print(f"Missing values after cleaning:")
    print(df.isnull().sum())
    
    df.to_parquet(CLEANED_DATA_PATH, index=False)
    print(f"Saved cleaned data to {CLEANED_DATA_PATH}")


def calculate_quality_score():
    """Compute completeness, validity, and consistency scores for the cleaned data."""
    if not os.path.exists(CLEANED_DATA_PATH):
        raise FileNotFoundError(f"Cleaned data file not found: {CLEANED_DATA_PATH}")
    
    df = pd.read_parquet(CLEANED_DATA_PATH)
    total_records = len(df)
    
    # Calculate completeness scores
    completeness_scores = {}
    for col in df.columns:
        completeness = (total_records - df[col].isnull().sum()) / total_records * 100
        completeness_scores[col] = round(completeness, 2)
    
    # Calculate validity scores
    validity_scores = {}
    # Email validity
    valid_emails = df["email"].str.match(r"^[a-zA-Z0-9._%+-]+@[a-zA-Z0-9.-]+\.[a-zA-Z]{2,}$", na=False)
    validity_scores["email"] = round((valid_emails.sum() / total_records) * 100, 2)
    
    # Phone validity (10 digits)
    valid_phones = df["phone"].str.len() == 10
    validity_scores["phone"] = round((valid_phones.sum() / total_records) * 100, 2)
    
    # Age validity (18-100)
    valid_ages = (df["age"] >= 18) & (df["age"] <= 100)
    validity_scores["age"] = round((valid_ages.sum() / total_records) * 100, 2)
    
    # Income validity (positive)
    valid_income = df["income"] > 0
    validity_scores["income"] = round((valid_income.sum() / total_records) * 100, 2)
    
    # Calculate consistency scores
    consistency_scores = {}
    # State-city consistency (simplified check)
    state_city_map = {
        "NY": "New York",
        "CA": "Los Angeles",
        "IL": "Chicago",
        "TX": "Houston",
        "AZ": "Phoenix"
    }
    consistent_state_city = df.apply(
        lambda row: state_city_map.get(row["state"]) == row["city"], axis=1
    )
    consistency_scores["state_city"] = round((consistent_state_city.sum() / total_records) * 100, 2)
    
    # Overall scores
    overall_completeness = round(np.mean(list(completeness_scores.values())), 2)
    overall_validity = round(np.mean(list(validity_scores.values())), 2)
    overall_consistency = round(np.mean(list(consistency_scores.values())), 2)
    
    dq_scores = {
        "timestamp": datetime.now().isoformat(),
        "total_records": total_records,
        "completeness": completeness_scores,
        "validity": validity_scores,
        "consistency": consistency_scores,
        "overall_scores": {
            "completeness": overall_completeness,
            "validity": overall_validity,
            "consistency": overall_consistency,
            "total_quality": round((overall_completeness + overall_validity + overall_consistency) / 3, 2)
        }
    }
    
    # Save scores to XCom for downstream tasks
    return dq_scores


def feature_engineering():
    """Derive additional customer features from the cleaned data."""
    if not os.path.exists(CLEANED_DATA_PATH):
        raise FileNotFoundError(f"Cleaned data file not found: {CLEANED_DATA_PATH}")
    
    df = pd.read_parquet(CLEANED_DATA_PATH)
    
    print("=== Feature Engineering ===")
    
    # Age group feature
    df["age_group"] = pd.cut(
        df["age"],
        bins=[0, 25, 35, 50, 65, 100],
        labels=["18-25", "26-35", "36-50", "51-65", "66+"]
    )
    
    # Income category
    df["income_category"] = pd.cut(
        df["income"],
        bins=[0, 30000, 50000, 75000, 100000, float("inf")],
        labels=["Low", "Medium-Low", "Medium", "Medium-High", "High"]
    )
    
    # Customer tenure (days since registration)
    df["tenure_days"] = (datetime.now() - df["registration_date"]).dt.days
    
    # Email domain feature
    df["email_domain"] = df["email"].str.split("@").str[1]
    
    # Has complete contact info
    df["has_complete_contact"] = (~df["email"].isnull() & ~df["phone"].isnull()).astype(int)
    
    # Region feature
    region_map = {"NY": "Northeast", "CA": "West", "IL": "Midwest", "TX": "South", "AZ": "West"}
    df["region"] = df["state"].map(region_map)
    
    # Income per age (proxy for earning potential)
    df["income_per_age"] = df["income"] / df["age"]
    
    print(f"Added features: {list(df.columns)}")
    print(f"Final shape: {df.shape}")
    
    df.to_parquet(FINAL_DATA_PATH, index=False)
    print(f"Saved feature-engineered data to {FINAL_DATA_PATH}")


def save_and_report(ti):
    """Save final outputs and produce a data-quality report."""
    # Get DQ scores from upstream task
    dq_scores = ti.xcom_pull(task_ids="calculate_quality_score")
    
    if not os.path.exists(FINAL_DATA_PATH):
        raise FileNotFoundError(f"Final data file not found: {FINAL_DATA_PATH}")
    
    # Read final data
    df = pd.read_parquet(FINAL_DATA_PATH)
    
    # Save cleaned data as CSV
    timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
    csv_path = os.path.join(PROCESSING_DIR, f"cleaned_customers_{timestamp}.csv")
    df.to_csv(csv_path, index=False)
    print(f"Saved CSV export to {csv_path}")
    
    # Create and save quality report
    report = {
        "report_metadata": {
            "generated_at": datetime.now().isoformat(),
            "pipeline_version": "1.0.0",
            "data_source": "synthetic_customer_data"
        },
        "data_summary": {
            "total_records": len(df),
            "total_features": len(df.columns),
            "feature_list": list(df.columns)
        },
        "quality_scores": dq_scores,
        "data_distribution": {
            "age_groups": df["age_group"].value_counts().to_dict(),
            "income_categories": df["income_category"].value_counts().to_dict(),
            "regions": df["region"].value_counts().to_dict()
        }
    }
    
    report_path = os.path.join(PROCESSING_DIR, f"dq_report_{timestamp}.json")
    with open(report_path, "w") as f:
        json.dump(report, f, indent=2, default=str)
    
    print(f"Saved quality report to {report_path}")
    print("\n=== Quality Summary ===")
    print(f"Overall Quality Score: {dq_scores['overall_scores']['total_quality']}%")
    print(f"Completeness: {dq_scores['overall_scores']['completeness']}%")
    print(f"Validity: {dq_scores['overall_scores']['validity']}%")
    print(f"Consistency: {dq_scores['overall_scores']['consistency']}%")


# Define tasks
generate_synthetic_data_task = PythonOperator(
    task_id="generate_synthetic_data",
    python_callable=generate_synthetic_data,
    op_kwargs={"num_rows": 3500},
    dag=dag,
)

explore_raw_data_task = PythonOperator(
    task_id="explore_raw_data",
    python_callable=explore_raw_data,
    dag=dag,
)

clean_data_task = PythonOperator(
    task_id="clean_data",
    python_callable=clean_data,
    dag=dag,
)

calculate_quality_score_task = PythonOperator(
    task_id="calculate_quality_score",
    python_callable=calculate_quality_score,
    dag=dag,
)

feature_engineering_task = PythonOperator(
    task_id="feature_engineering",
    python_callable=feature_engineering,
    dag=dag,
)

save_and_report_task = PythonOperator(
    task_id="save_and_report",
    python_callable=save_and_report,
    dag=dag,
)

# Set up dependencies
generate_synthetic_data_task >> [explore_raw_data_task, clean_data_task]
clean_data_task >> [calculate_quality_score_task, feature_engineering_task]
[calculate_quality_score_task, feature_engineering_task] >> save_and_report_task