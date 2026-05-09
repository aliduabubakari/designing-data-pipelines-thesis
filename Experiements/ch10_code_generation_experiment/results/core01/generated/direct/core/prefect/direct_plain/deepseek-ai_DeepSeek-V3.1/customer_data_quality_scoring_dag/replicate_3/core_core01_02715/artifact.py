import pandas as pd
import numpy as np
import json
from datetime import datetime
from pathlib import Path
from prefect import flow, task
from prefect.tasks import task_inputs
import prefect

@task(retries=1, retry_delay_seconds=300)
def generate_synthetic_data(num_rows: int = 3500) -> str:
    """Generate synthetic customer data and save as parquet."""
    output_path = "/tmp/airflow_dq_processing/raw_customers.parquet"
    Path("/tmp/airflow_dq_processing").mkdir(parents=True, exist_ok=True)
    
    # Generate synthetic data
    np.random.seed(42)
    data = pd.DataFrame({
        'customer_id': range(num_rows),
        'name': [f'Customer_{i}' for i in range(num_rows)],
        'email': [f'customer_{i}@example.com' for i in range(num_rows)],
        'age': np.random.randint(18, 80, num_rows),
        'income': np.random.normal(50000, 15000, num_rows).astype(int),
        'signup_date': pd.date_range('2020-01-01', periods=num_rows, freq='D'),
        'region': np.random.choice(['North', 'South', 'East', 'West'], num_rows)
    })
    
    data.to_parquet(output_path)
    return output_path

@task(retries=1, retry_delay_seconds=300)
def explore_raw_data(raw_data_path: str) -> None:
    """Perform exploratory analysis on raw customer data."""
    df = pd.read_parquet(raw_data_path)
    
    # Basic exploratory analysis
    print(f"Raw data shape: {df.shape}")
    print(f"Columns: {df.columns.tolist()}")
    print(f"Data types:\n{df.dtypes}")
    print(f"Missing values:\n{df.isnull().sum()}")
    print(f"Basic statistics:\n{df.describe()}")

@task(retries=1, retry_delay_seconds=300)
def clean_data(raw_data_path: str) -> str:
    """Clean and standardize the raw customer dataset."""
    output_path = "/tmp/airflow_dq_processing/cleaned_customers.parquet"
    df = pd.read_parquet(raw_data_path)
    
    # Basic cleaning operations
    df = df.dropna()
    df['email'] = df['email'].str.lower()
    df['age'] = df['age'].clip(18, 100)
    df['income'] = df['income'].clip(0, None)
    
    df.to_parquet(output_path)
    return output_path

@task(retries=1, retry_delay_seconds=300)
def calculate_quality_score(cleaned_data_path: str) -> dict:
    """Compute data quality scores for completeness, validity, and consistency."""
    df = pd.read_parquet(cleaned_data_path)
    
    # Calculate quality scores
    completeness_score = (1 - df.isnull().sum().sum() / df.size) * 100
    validity_score = ((df['age'] >= 18).sum() / len(df)) * 100
    consistency_score = (df['income'] >= 0).sum() / len(df) * 100
    
    dq_scores = {
        'completeness': round(completeness_score, 2),
        'validity': round(validity_score, 2),
        'consistency': round(consistency_score, 2),
        'total_records': len(df),
        'timestamp': datetime.now().isoformat()
    }
    
    return dq_scores

@task(retries=1, retry_delay_seconds=300)
def feature_engineering(cleaned_data_path: str) -> str:
    """Derive additional customer features from cleaned data."""
    output_path = "/tmp/airflow_dq_processing/final_customers.parquet"
    df = pd.read_parquet(cleaned_data_path)
    
    # Feature engineering
    df['income_category'] = pd.cut(df['income'], 
                                  bins=[0, 30000, 60000, 90000, float('inf')],
                                  labels=['Low', 'Medium', 'High', 'Very High'])
    df['age_group'] = pd.cut(df['age'], 
                           bins=[18, 30, 40, 50, 60, 100],
                           labels=['18-29', '30-39', '40-49', '50-59', '60+'])
    df['customer_tenure_days'] = (datetime.now() - df['signup_date']).dt.days
    
    df.to_parquet(output_path)
    return output_path

@task(retries=1, retry_delay_seconds=300)
def save_and_report(dq_scores: dict, final_data_path: str) -> None:
    """Save final outputs and produce data quality report."""
    # Save CSV export
    df = pd.read_parquet(final_data_path)
    csv_path = f"/tmp/airflow_dq_processing/cleaned_customers_{datetime.now().strftime('%Y%m%d_%H%M%S')}.csv"
    df.to_csv(csv_path, index=False)
    
    # Save quality report
    report_path = f"/tmp/airflow_dq_processing/dq_report_{datetime.now().strftime('%Y%m%d_%H%M%S')}.json"
    with open(report_path, 'w') as f:
        json.dump(dq_scores, f, indent=2)
    
    print(f"CSV export saved to: {csv_path}")
    print(f"Quality report saved to: {report_path}")
    print(f"Data quality scores: {dq_scores}")

@flow(name="customer_dq_scoring_pipeline")
def customer_dq_scoring_pipeline():
    """Main flow for customer data quality scoring pipeline."""
    # Create processing directory
    Path("/tmp/airflow_dq_processing").mkdir(parents=True, exist_ok=True)
    
    # Generate synthetic data
    raw_data_path = generate_synthetic_data()
    
    # Parallel execution: exploration and cleaning
    explore_future = explore_raw_data.submit(raw_data_path)
    cleaned_data_path = clean_data.submit(raw_data_path)
    
    # Wait for both tasks to complete
    explore_future.result()
    cleaned_data_path.result()
    
    # Parallel execution: quality scoring and feature engineering
    dq_scores_future = calculate_quality_score.submit(cleaned_data_path)
    final_data_path = feature_engineering.submit(cleaned_data_path)
    
    # Gather results
    dq_scores = dq_scores_future.result()
    final_data_path_result = final_data_path.result()
    
    # Final step
    save_and_report(dq_scores, final_data_path_result)

if __name__ == "__main__":
    # Schedule deployment would be configured here if needed
    # Example: customer_dq_scoring_pipeline.serve(name="customer-dq-scoring", schedule=CronSchedule("0 0 * * *"))
    customer_dq_scoring_pipeline()