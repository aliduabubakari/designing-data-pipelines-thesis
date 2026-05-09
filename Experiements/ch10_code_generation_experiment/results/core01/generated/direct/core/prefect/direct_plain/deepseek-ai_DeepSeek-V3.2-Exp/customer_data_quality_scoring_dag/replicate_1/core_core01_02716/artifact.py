import pandas as pd
import numpy as np
import json
import os
from datetime import datetime
from pathlib import Path
from typing import Dict, Any
import prefect
from prefect import flow, task
from prefect.tasks import task_input_hash
from prefect.futures import PrefectFuture
from prefect.logging import get_run_logger

# Constants
PROCESSING_DIR = Path("/tmp/airflow_dq_processing")
PROCESSING_DIR.mkdir(parents=True, exist_ok=True)

@task(retries=1, retry_delay_seconds=300, cache_key_fn=task_input_hash)
def generate_synthetic_data(num_rows: int = 3500) -> Path:
    """Generate synthetic customer records."""
    logger = get_run_logger()
    logger.info(f"Generating {num_rows} synthetic customer records")
    
    # Create synthetic data
    np.random.seed(42)
    
    # Generate customer data
    customer_ids = [f"CUST{str(i).zfill(6)}" for i in range(num_rows)]
    ages = np.random.randint(18, 80, num_rows)
    incomes = np.random.normal(50000, 15000, num_rows).astype(int)
    # Some missing values
    ages_with_nulls = ages.copy()
    ages_with_nulls[np.random.choice(num_rows, int(num_rows*0.05), replace=False)] = np.nan
    
    # Create DataFrame
    df = pd.DataFrame({
        'customer_id': customer_ids,
        'age': ages_with_nulls,
        'income': incomes,
        'signup_date': pd.date_range('2020-01-01', periods=num_rows, freq='D'),
        'email': [f"user{i}@example.com" for i in range(num_rows)],
        'region': np.random.choice(['North', 'South', 'East', 'West'], num_rows),
        'active': np.random.choice([True, False], num_rows, p=[0.7, 0.3])
    })
    
    # Save to parquet
    output_path = PROCESSING_DIR / "raw_customers.parquet"
    df.to_parquet(output_path)
    logger.info(f"Saved raw data to {output_path}")
    
    return output_path

@task(retries=1, retry_delay_seconds=300)
def explore_raw_data(raw_data_path: Path) -> Dict[str, Any]:
    """Perform exploratory analysis on the raw customer data."""
    logger = get_run_logger()
    logger.info(f"Exploring raw data from {raw_data_path}")
    
    # Load data
    df = pd.read_parquet(raw_data_path)
    
    # Perform exploratory analysis
    exploration_results = {
        'total_records': len(df),
        'columns': list(df.columns),
        'data_types': {col: str(dtype) for col, dtype in df.dtypes.items()},
        'missing_values': df.isnull().sum().to_dict(),
        'numeric_stats': {
            'age': {
                'mean': df['age'].mean(),
                'std': df['age'].std(),
                'min': df['age'].min(),
                'max': df['age'].max()
            },
            'income': {
                'mean': df['income'].mean(),
                'std': df['income'].std(),
                'min': df['income'].min(),
                'max': df['income'].max()
            }
        },
        'categorical_stats': {
            'region_counts': df['region'].value_counts().to_dict(),
            'active_counts': df['active'].value_counts().to_dict()
        }
    }
    
    logger.info(f"Exploration complete. Found {len(df)} records.")
    logger.info(f"Missing values: {exploration_results['missing_values']}")
    
    return exploration_results

@task(retries=1, retry_delay_seconds=300, cache_key_fn=task_input_hash)
def clean_data(raw_data_path: Path) -> Path:
    """Clean and standardize the raw customer dataset."""
    logger = get_run_logger()
    logger.info(f"Cleaning data from {raw_data_path}")
    
    # Load data
    df = pd.read_parquet(raw_data_path)
    
    # Cleaning operations
    # 1. Remove duplicates
    df = df.drop_duplicates(subset=['customer_id'])
    
    # 2. Handle missing values in age (fill with median)
    age_median = df['age'].median()
    df['age'] = df['age'].fillna(age_median)
    
    # 3. Standardize region names
    df['region'] = df['region'].str.strip().str.title()
    
    # 4. Ensure email format consistency
    df['email'] = df['email'].str.lower()
    
    # 5. Remove unrealistic incomes (negative or extremely high)
    df = df[(df['income'] > 0) & (df['income'] < 1000000)]
    
    # Save cleaned data
    output_path = PROCESSING_DIR / "cleaned_customers.parquet"
    df.to_parquet(output_path)
    
    logger.info(f"Cleaned data saved to {output_path}. "
                f"Records before: {len(pd.read_parquet(raw_data_path))}, "
                f"after: {len(df)}")
    
    return output_path

@task(retries=1, retry_delay_seconds=300)
def calculate_quality_score(cleaned_data_path: Path) -> Dict[str, float]:
    """Compute completeness, validity, and consistency scores for the cleaned data."""
    logger = get_run_logger()
    logger.info(f"Calculating quality scores for {cleaned_data_path}")
    
    # Load cleaned data
    df = pd.read_parquet(cleaned_data_path)
    
    # Calculate completeness score (percentage of non-null values)
    total_cells = df.size
    non_null_cells = df.notnull().sum().sum()
    completeness_score = (non_null_cells / total_cells) * 100 if total_cells > 0 else 0
    
    # Calculate validity score (percentage of valid values)
    # For age: between 18 and 100
    valid_age = df['age'].between(18, 100).sum() / len(df) * 100
    # For income: positive
    valid_income = (df['income'] > 0).sum() / len(df) * 100
    # For email: contains @
    valid_email = df['email'].str.contains('@').sum() / len(df) * 100
    
    validity_score = (valid_age + valid_income + valid_email) / 3
    
    # Calculate consistency score (data follows expected patterns)
    # Check region consistency (should be in allowed set)
    allowed_regions = {'North', 'South', 'East', 'West'}
    region_consistency = df['region'].isin(allowed_regions).sum() / len(df) * 100
    
    # Check date consistency (signup_date should be in reasonable range)
    min_date = pd.Timestamp('2010-01-01')
    max_date = pd.Timestamp.now()
    date_consistency = df['signup_date'].between(min_date, max_date).sum() / len(df) * 100
    
    consistency_score = (region_consistency + date_consistency) / 2
    
    # Overall quality score
    overall_score = (completeness_score + validity_score + consistency_score) / 3
    
    scores = {
        'completeness_score': round(completeness_score, 2),
        'validity_score': round(validity_score, 2),
        'consistency_score': round(consistency_score, 2),
        'overall_score': round(overall_score, 2),
        'total_records': len(df)
    }
    
    logger.info(f"Quality scores calculated: {scores}")
    
    return scores

@task(retries=1, retry_delay_seconds=300)
def feature_engineering(cleaned_data_path: Path) -> Path:
    """Derive additional customer features from the cleaned data."""
    logger = get_run_logger()
    logger.info(f"Performing feature engineering on {cleaned_data_path}")
    
    # Load cleaned data
    df = pd.read_parquet(cleaned_data_path)
    
    # Feature engineering
    # 1. Age groups
    bins = [0, 25, 35, 45, 55, 65, 100]
    labels = ['18-25', '26-35', '36-45', '46-55', '56-65', '65+']
    df['age_group'] = pd.cut(df['age'], bins=bins, labels=labels, right=False)
    
    # 2. Income categories
    income_bins = [0, 30000, 60000, 90000, 120000, float('inf')]
    income_labels = ['Low', 'Medium', 'High', 'Very High', 'Premium']
    df['income_category'] = pd.cut(df['income'], bins=income_bins, labels=income_labels)
    
    # 3. Customer tenure (days since signup)
    df['tenure_days'] = (pd.Timestamp.now() - df['signup_date']).dt.days
    
    # 4. Customer value score (simple heuristic)
    df['value_score'] = (df['income'] / 10000) * (df['tenure_days'] / 365)
    
    # 5. Region-income interaction
    region_income_mean = df.groupby('region')['income'].transform('mean')
    df['income_vs_region'] = df['income'] / region_income_mean
    
    # Save final data
    output_path = PROCESSING_DIR / "final_customers.parquet"
    df.to_parquet(output_path)
    
    logger.info(f"Feature engineering complete. Added {len(df.columns) - 6} new features.")
    logger.info(f"Final data saved to {output_path}")
    
    return output_path

@task(retries=1, retry_delay_seconds=300)
def save_and_report(dq_scores: Dict[str, float], final_data_path: Path) -> Dict[str, Path]:
    """Save final outputs and produce a data-quality report."""
    logger = get_run_logger()
    logger.info("Saving final outputs and generating report")
    
    timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
    
    # 1. Load final data and save as CSV
    df = pd.read_parquet(final_data_path)
    csv_path = PROCESSING_DIR / f"cleaned_customers_{timestamp}.csv"
    df.to_csv(csv_path, index=False)
    
    # 2. Create and save quality report
    report = {
        'generated_at': datetime.now().isoformat(),
        'data_quality_scores': dq_scores,
        'output_files': {
            'final_parquet': str(final_data_path),
            'csv_export': str(csv_path)
        },
        'summary_statistics': {
            'total_customers': len(df),
            'columns': list(df.columns),
            'age_groups': df['age_group'].value_counts().to_dict(),
            'income_categories': df['income_category'].value_counts().to_dict(),
            'regions': df['region'].value_counts().to_dict()
        }
    }
    
    report_path = PROCESSING_DIR / f"dq_report_{timestamp}.json"
    with open(report_path, 'w') as f:
        json.dump(report, f, indent=2, default=str)
    
    logger.info(f"CSV export saved to {csv_path}")
    logger.info(f"Quality report saved to {report_path}")
    logger.info(f"Overall data quality score: {dq_scores['overall_score']}")
    
    return {
        'csv_path': csv_path,
        'report_path': report_path,
        'final_data_path': final_data_path
    }

@flow(name="customer_dq_scoring_pipeline")
def customer_dq_scoring_pipeline(num_rows: int = 3500):
    """Main flow for customer data quality scoring pipeline."""
    logger = get_run_logger()
    logger.info("Starting Customer Data Quality Scoring Pipeline")
    
    # Step 1: Generate synthetic data
    raw_data_path = generate_synthetic_data(num_rows)
    
    # Step 2: Explore raw data (side branch, doesn't block main flow)
    explore_future = explore_raw_data.submit(raw_data_path)
    
    # Step 3: Clean data
    cleaned_data_path = clean_data(raw_data_path)
    
    # Step 4 & 5: Parallel execution of quality scoring and feature engineering
    # These can run in parallel since they both depend on cleaned_data_path
    quality_scores_future = calculate_quality_score.submit(cleaned_data_path)
    final_data_future = feature_engineering.submit(cleaned_data_path)
    
    # Step 6: Save and report (depends on both parallel tasks)
    # Wait for both futures to complete
    quality_scores = quality_scores_future.result()
    final_data_path = final_data_future.result()
    
    outputs = save_and_report(quality_scores, final_data_path)
    
    # Also wait for exploration to complete (for completeness)
    exploration_results = explore_future.result()
    
    logger.info("Customer Data Quality Scoring Pipeline completed successfully")
    logger.info(f"Exploration results: {exploration_results['total_records']} records analyzed")
    logger.info(f"Final outputs: {outputs}")
    
    return outputs

if __name__ == "__main__":
    # Execute the flow locally
    # Note: For production scheduling, create a deployment with:
    # prefect deployment build pipeline.py:customer_dq_scoring_pipeline -n dq-scoring-deployment
    # Then apply scheduling via: prefect deployment apply customer_dq_scoring_pipeline-deployment.yaml
    # Example schedule: cron="0 2 * * *" for daily at 2 AM
    customer_dq_scoring_pipeline()