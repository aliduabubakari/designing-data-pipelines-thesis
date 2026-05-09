import os
import pandas as pd
import numpy as np
from datetime import datetime
from prefect import flow, task

# Processing directory
PROCESSING_DIR = "/tmp/airflow_dq_processing"

@task(retries=1, retry_delay_seconds=300)
def generate_synthetic_data(num_rows: int = 3500) -> str:
    """Generate synthetic customer records and save as parquet."""
    os.makedirs(PROCESSING_DIR, exist_ok=True)
    output_path = os.path.join(PROCESSING_DIR, "raw_customers.parquet")
    
    # Generate synthetic data
    np.random.seed(42)
    data = {
        "customer_id": range(1, num_rows + 1),
        "name": [f"Customer_{i}" for i in range(1, num_rows + 1)],
        "email": [f"customer{i}@example.com" for i in range(1, num_rows + 1)],
        "age": np.random.randint(18, 70, num_rows),
        "city": np.random.choice(["New York", "London", "Tokyo", "Paris"], num_rows),
        "signup_date": pd.date_range("2020-01-01", periods=num_rows, freq="D").strftime("%Y-%m-%d"),
        "income": np.random.normal(50000, 15000, num_rows).astype(int)
    }
    # Introduce some nulls
    df = pd.DataFrame(data)
    for col in ["name", "email", "city"]:
        df.loc[df.sample(frac=0.05).index, col] = None
    
    df.to_parquet(output_path, index=False)
    return output_path

@task(retries=1, retry_delay_seconds=300)
def explore_raw_data(input_path: str) -> None:
    """Perform exploratory analysis on raw customer data."""
    df = pd.read_parquet(input_path)
    # Basic exploration (could be expanded)
    print(f"Raw data shape: {df.shape}")
    print(f"Columns: {df.columns.tolist()}")
    print(f"Null counts:\n{df.isnull().sum()}")

@task(retries=1, retry_delay_seconds=300)
def clean_data(input_path: str) -> str:
    """Clean and standardize the raw customer dataset."""
    output_path = os.path.join(PROCESSING_DIR, "cleaned_customers.parquet")
    df = pd.read_parquet(input_path)
    
    # Standardize strings
    df["name"] = df["name"].str.title() if df["name"].dtype == "object" else df["name"]
    df["city"] = df["city"].str.title() if df["city"].dtype == "object" else df["city"]
    df["email"] = df["email"].str.lower() if df["email"].dtype == "object" else df["email"]
    
    # Handle missing values
    df["name"] = df["name"].fillna("Unknown")
    df["city"] = df["city"].fillna("Unknown")
    df["email"] = df["email"].fillna("no-email@example.com")
    df["age"] = df["age"].fillna(df["age"].median())
    df["income"] = df["income"].fillna(df["income"].median())
    
    # Ensure correct types
    df["age"] = df["age"].astype(int)
    df["income"] = df["income"].astype(int)
    
    df.to_parquet(output_path, index=False)
    return output_path

@task(retries=1, retry_delay_seconds=300)
def calculate_quality_score(input_path: str) -> dict:
    """Compute completeness, validity, and consistency scores."""
    df = pd.read_parquet(input_path)
    total_cells = df.shape[0] * df.shape[1]
    non_null_cells = df.count().sum()
    
    completeness = non_null_cells / total_cells if total_cells > 0 else 0.0
    
    # Validity: check email format and age range
    valid_email = df["email"].str.contains(r"@", na=False).mean()
    valid_age = ((df["age"] >= 18) & (df["age"] <= 100)).mean()
    validity = (valid_email + valid_age) / 2
    
    # Consistency: check that income is positive and city names are standardized
    consistent_income = (df["income"] > 0).mean()
    # City names should be title case (already standardized)
    consistent_city = (df["city"] == df["city"].str.title()).mean()
    consistency = (consistent_income + consistent_city) / 2
    
    return {
        "completeness": round(completeness, 4),
        "validity": round(validity, 4),
        "consistency": round(consistency, 4),
        "overall_score": round((completeness + validity + consistency) / 3, 4)
    }

@task(retries=1, retry_delay_seconds=300)
def feature_engineering(input_path: str) -> str:
    """Derive additional customer features from cleaned data."""
    output_path = os.path.join(PROCESSING_DIR, "final_customers.parquet")
    df = pd.read_parquet(input_path)
    
    # Convert signup_date to datetime and extract features
    df["signup_date"] = pd.to_datetime(df["signup_date"])
    df["signup_year"] = df["signup_date"].dt.year
    df["signup_month"] = df["signup_date"].dt.month
    df["signup_day"] = df["signup_date"].dt.day
    df["signup_weekday"] = df["signup_date"].dt.weekday
    
    # Create new features
    df["is_adult"] = (df["age"] >= 18).astype(int)
    df["income_bracket"] = pd.cut(
        df["income"], 
        bins=[0, 30000, 60000, 100000, np.inf], 
        labels=["low", "medium", "high", "very_high"]
    )
    df["email_domain"] = df["email"].str.split("@").str[1]
    
    # Drop intermediate date column
    df = df.drop(columns=["signup_date"])
    
    df.to_parquet(output_path, index=False)
    return output_path

@task(retries=1, retry_delay_seconds=300)
def save_and_report(dq_scores: dict, final_customers_path: str) -> None:
    """Save final outputs and produce a data-quality report."""
    timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
    
    # Save final customers as CSV
    csv_path = os.path.join(PROCESSING_DIR, f"cleaned_customers_{timestamp}.csv")
    df_final = pd.read_parquet(final_customers_path)
    df_final.to_csv(csv_path, index=False)
    
    # Create and save quality report
    report = {
        "generated_at": datetime.now().isoformat(),
        "data_quality_scores": dq_scores,
        "output_files": {
            "final_customers_parquet": final_customers_path,
            "final_customers_csv": csv_path
        },
        "summary": {
            "total_customers": len(df_final),
            "features_count": len(df_final.columns)
        }
    }
    
    report_path = os.path.join(PROCESSING_DIR, f"dq_report_{timestamp}.json")
    pd.Series(report).to_json(report_path, indent=2)

@flow(name="customer_dq_scoring_pipeline")
def customer_dq_scoring_pipeline():
    """
    Customer Data Quality Scoring Pipeline.
    Generates synthetic data, cleans it, computes quality scores, 
    engineers features, and saves final outputs with quality report.
    
    Note: Schedule deployment would be configured separately in Prefect UI/API.
    """
    # Create processing directory
    os.makedirs(PROCESSING_DIR, exist_ok=True)
    
    # Step 1: Generate synthetic data
    raw_data_path = generate_synthetic_data.submit().result()
    
    # Step 2: Explore raw data (side branch - runs in parallel with clean_data)
    explore_raw_data.submit(raw_data_path).result()
    
    # Step 3: Clean data
    cleaned_data_path = clean_data.submit(raw_data_path).result()
    
    # Step 4: Fan-out - parallel processing of cleaned data
    dq_scores_future = calculate_quality_score.submit(cleaned_data_path)
    final_customers_future = feature_engineering.submit(cleaned_data_path)
    
    # Gather results from parallel tasks
    dq_scores = dq_scores_future.result()
    final_customers_path = final_customers_future.result()
    
    # Step 5: Save final outputs and report
    save_and_report.submit(dq_scores, final_customers_path).result()

if __name__ == "__main__":
    customer_dq_scoring_pipeline()