import os
import json
import pandas as pd
import numpy as np
from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.utils.dates import days_ago

# Default arguments
default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'start_date': days_ago(1),
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

# Define the DAG
dag = DAG(
    dag_id='customer_data_quality_scoring_dag',
    default_args=default_args,
    schedule_interval=None,
    catchup=False,
    description='Generate synthetic customer data, clean it, compute data-quality scores, engineer features, and save final outputs plus a quality report',
    tags=['data_quality', 'customer_data'],
)

# Processing directory
PROCESSING_DIR = '/tmp/airflow_dq_processing'

def ensure_processing_dir():
    """Ensure the processing directory exists."""
    os.makedirs(PROCESSING_DIR, exist_ok=True)

def generate_synthetic_data(**context):
    """Generate synthetic customer records."""
    ensure_processing_dir()
    
    # Generate synthetic data
    num_rows = 3500
    np.random.seed(42)
    
    data = {
        'customer_id': range(1, num_rows + 1),
        'first_name': [f'Name_{i}' for i in range(num_rows)],
        'last_name': [f'Surname_{i}' for i in range(num_rows)],
        'email': [f'user{i}@example.com' if i % 10 != 0 else None for i in range(num_rows)],
        'phone': [f'+1-555-{i:04d}' if i % 15 != 0 else None for i in range(num_rows)],
        'age': np.random.randint(18, 80, num_rows),
        'income': np.random.normal(50000, 15000, num_rows),
        'registration_date': pd.date_range('2020-01-01', periods=num_rows, freq='H'),
        'last_purchase_date': pd.date_range('2023-01-01', periods=num_rows, freq='D') + pd.Timedelta(days=np.random.randint(-365, 0, num_rows)),
        'total_purchases': np.random.poisson(10, num_rows),
        'loyalty_score': np.random.uniform(0, 100, num_rows)
    }
    
    df = pd.DataFrame(data)
    
    # Introduce some data quality issues
    df.loc[df.sample(frac=0.05).index, 'age'] = np.nan
    df.loc[df.sample(frac=0.03).index, 'income'] = -1  # Invalid negative income
    df.loc[df.sample(frac=0.02).index, 'loyalty_score'] = 150  # Invalid score > 100
    
    # Save to parquet
    output_path = os.path.join(PROCESSING_DIR, 'raw_customers.parquet')
    df.to_parquet(output_path, index=False)
    
    print(f"Generated {len(df)} synthetic customer records to {output_path}")

def explore_raw_data(**context):
    """Perform exploratory analysis on the raw customer data."""
    input_path = os.path.join(PROCESSING_DIR, 'raw_customers.parquet')
    df = pd.read_parquet(input_path)
    
    print("=== Raw Data Exploration ===")
    print(f"Shape: {df.shape}")
    print(f"Columns: {list(df.columns)}")
    print("\nData types:")
    print(df.dtypes)
    print("\nMissing values:")
    print(df.isnull().sum())
    print("\nBasic statistics:")
    print(df.describe())
    print("\nSample data:")
    print(df.head())

def clean_data(**context):
    """Clean and standardize the raw customer dataset."""
    input_path = os.path.join(PROCESSING_DIR, 'raw_customers.parquet')
    df = pd.read_parquet(input_path)
    
    print("=== Data Cleaning ===")
    
    # Clean age: fill missing values with median
    median_age = df['age'].median()
    df['age'] = df['age'].fillna(median_age)
    
    # Clean income: replace negative values with median
    median_income = df[df['income'] > 0]['income'].median()
    df.loc[df['income'] <= 0, 'income'] = median_income
    
    # Clean loyalty_score: cap at 100
    df['loyalty_score'] = df['loyalty_score'].clip(upper=100)
    
    # Clean email: fill missing with placeholder
    df['email'] = df['email'].fillna('no_email@example.com')
    
    # Clean phone: fill missing with placeholder
    df['phone'] = df['phone'].fillna('000-000-0000')
    
    # Remove duplicates
    initial_count = len(df)
    df = df.drop_duplicates()
    removed_duplicates = initial_count - len(df)
    
    print(f"Removed {removed_duplicates} duplicate records")
    print(f"Final shape: {df.shape}")
    
    # Save cleaned data
    output_path = os.path.join(PROCESSING_DIR, 'cleaned_customers.parquet')
    df.to_parquet(output_path, index=False)
    
    print(f"Saved cleaned data to {output_path}")

def calculate_quality_score(**context):
    """Compute completeness, validity, and consistency scores for the cleaned data."""
    input_path = os.path.join(PROCESSING_DIR, 'cleaned_customers.parquet')
    df = pd.read_parquet(input_path)
    
    print("=== Data Quality Scoring ===")
    
    # Calculate completeness score
    completeness_scores = {}
    for col in df.columns:
        completeness = (df[col].notna().sum() / len(df)) * 100
        completeness_scores[col] = completeness
    
    overall_completeness = np.mean(list(completeness_scores.values()))
    
    # Calculate validity scores
    validity_scores = {}
    
    # Age validity (should be between 0 and 120)
    valid_age = ((df['age'] >= 0) & (df['age'] <= 120)).sum() / len(df) * 100
    validity_scores['age'] = valid_age
    
    # Income validity (should be positive)
    valid_income = (df['income'] > 0).sum() / len(df) * 100
    validity_scores['income'] = valid_income
    
    # Loyalty score validity (should be between 0 and 100)
    valid_loyalty = ((df['loyalty_score'] >= 0) & (df['loyalty_score'] <= 100)).sum() / len(df) * 100
    validity_scores['loyalty_score'] = valid_loyalty
    
    # Email format validity
    email_pattern = df['email'].str.contains('@', na=False)
    valid_email = email_pattern.sum() / len(df) * 100
    validity_scores['email'] = valid_email
    
    overall_validity = np.mean(list(validity_scores.values()))
    
    # Calculate consistency scores
    consistency_scores = {}
    
    # Registration date should be before last purchase date
    date_consistency = (df['registration_date'] <= df['last_purchase_date']).sum() / len(df) * 100
    consistency_scores['date_consistency'] = date_consistency
    
    # Total purchases should correlate with loyalty score (basic check)
    purchase_loyalty_correlation = abs(df['total_purchases'].corr(df['loyalty_score']))
    consistency_scores['purchase_loyalty_correlation'] = purchase_loyalty_correlation * 100
    
    overall_consistency = np.mean(list(consistency_scores.values()))
    
    # Calculate overall quality score
    overall_quality = (overall_completeness + overall_validity + overall_consistency) / 3
    
    dq_scores = {
        'completeness': {
            'overall': overall_completeness,
            'by_column': completeness_scores
        },
        'validity': {
            'overall': overall_validity,
            'by_column': validity_scores
        },
        'consistency': {
            'overall': overall_consistency,
            'by_metric': consistency_scores
        },
        'overall_quality_score': overall_quality,
        'total_records': len(df),
        'timestamp': datetime.now().isoformat()
    }
    
    # Store scores in XCom for downstream tasks
    context['task_instance'].xcom_push(key='dq_scores', value=dq_scores)
    
    print(f"Overall Quality Score: {overall_quality:.2f}")
    print(f"Completeness: {overall_completeness:.2f}%")
    print(f"Validity: {overall_validity:.2f}%")
    print(f"Consistency: {overall_consistency:.2f}%")

def feature_engineering(**context):
    """Derive additional customer features from the cleaned data."""
    input_path = os.path.join(PROCESSING_DIR, 'cleaned_customers.parquet')
    df = pd.read_parquet(input_path)
    
    print("=== Feature Engineering ===")
    
    # Age groups
    df['age_group'] = pd.cut(df['age'], 
                            bins=[0, 25, 35, 50, 65, 100], 
                            labels=['18-25', '26-35', '36-50', '51-65', '65+'])
    
    # Income categories
    df['income_category'] = pd.cut(df['income'], 
                                   bins=[0, 30000, 50000, 75000, 100000, float('inf')],
                                   labels=['Low', 'Medium-Low', 'Medium', 'Medium-High', 'High'])
    
    # Customer tenure in days
    df['customer_tenure_days'] = (datetime.now() - df['registration_date']).dt.days
    
    # Days since last purchase
    df['days_since_last_purchase'] = (datetime.now() - df['last_purchase_date']).dt.days
    
    # Purchase frequency (purchases per month)
    df['purchase_frequency'] = df['total_purchases'] / (df['customer_tenure_days'] / 30)
    df['purchase_frequency'] = df['purchase_frequency'].fillna(0)
    
    # High-value customer flag
    df['is_high_value'] = ((df['income'] > df['income'].quantile(0.75)) & 
                          (df['loyalty_score'] > 70)).astype(int)
    
    # Email domain extraction
    df['email_domain'] = df['email'].str.split('@').str[1]
    
    # Age to income ratio
    df['age_to_income_ratio'] = df['age'] / (df['income'] / 1000)
    
    print(f"Added {len(df.columns) - 11} new features")
    print(f"Final shape: {df.shape}")
    
    # Save final data
    output_path = os.path.join(PROCESSING_DIR, 'final_customers.parquet')
    df.to_parquet(output_path, index=False)
    
    print(f"Saved feature-engineered data to {output_path}")

def save_and_report(**context):
    """Save final outputs and produce a data-quality report."""
    # Get DQ scores from XCom
    dq_scores = context['task_instance'].xcom_pull(task_ids='calculate_quality_score', key='dq_scores')
    
    # Load final data
    final_data_path = os.path.join(PROCESSING_DIR, 'final_customers.parquet')
    df = pd.read_parquet(final_data_path)
    
    print("=== Saving Outputs and Generating Report ===")
    
    # Save cleaned data as CSV
    timestamp = datetime.now().strftime('%Y%m%d_%H%M%S')
    csv_path = os.path.join(PROCESSING_DIR, f'cleaned_customers_{timestamp}.csv')
    df.to_csv(csv_path, index=False)
    print(f"Saved CSV export to {csv_path}")
    
    # Generate quality report
    report = {
        'pipeline_info': {
            'pipeline_id': 'customer_data_quality_scoring_dag',
            'execution_time': datetime.now().isoformat(),
            'total_records_processed': len(df)
        },
        'data_quality_scores': dq_scores,
        'data_summary': {
            'columns': list(df.columns),
            'data_types': df.dtypes.astype(str).to_dict(),
            'memory_usage_mb': df.memory_usage(deep=True).sum() / 1024 / 1024
        },
        'feature_engineering_summary': {
            'original_features': 11,
            'engineered_features': len(df.columns) - 11,
            'total_features': len(df.columns)
        }
    }
    
    # Save quality report
    report_path = os.path.join(PROCESSING_DIR, f'dq_report_{timestamp}.json')
    with open(report_path, 'w') as f:
        json.dump(report, f, indent=2, default=str)
    
    print(f"Saved quality report to {report_path}")
    print(f"Overall Quality Score: {dq_scores['overall_quality_score']:.2f}")

# Define tasks
generate_synthetic_data_task = PythonOperator(
    task_id='generate_synthetic_data',
    python_callable=generate_synthetic_data,
    dag=dag,
)

explore_raw_data_task = PythonOperator(
    task_id='explore_raw_data',
    python_callable=explore_raw_data,
    dag=dag,
)

clean_data_task = PythonOperator(
    task_id='clean_data',
    python_callable=clean_data,
    dag=dag,
)

calculate_quality_score_task = PythonOperator(
    task_id='calculate_quality_score',
    python_callable=calculate_quality_score,
    dag=dag,
)

feature_engineering_task = PythonOperator(
    task_id='feature_engineering',
    python_callable=feature_engineering,
    dag=dag,
)

save_and_report_task = PythonOperator(
    task_id='save_and_report',
    python_callable=save_and_report,
    dag=dag,
)

# Define dependencies
generate_synthetic_data_task >> [explore_raw_data_task, clean_data_task]
clean_data_task >> [calculate_quality_score_task, feature_engineering_task]
[calculate_quality_score_task, feature_engineering_task] >> save_and_report_task