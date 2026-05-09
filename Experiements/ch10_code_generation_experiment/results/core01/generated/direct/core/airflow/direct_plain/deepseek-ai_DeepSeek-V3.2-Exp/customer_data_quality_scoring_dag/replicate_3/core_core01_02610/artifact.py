import json
import os
import pandas as pd
import numpy as np
from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.empty import EmptyOperator
from airflow.utils.dates import days_ago

# Default arguments for the DAG
default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

# Define the DAG
with DAG(
    dag_id='customer_data_quality_scoring_dag',
    default_args=default_args,
    description='Generate synthetic customer data, clean it, compute data-quality scores, engineer features, and save final outputs plus a quality report.',
    schedule_interval=None,  # Unknown schedule, set to None
    start_date=days_ago(1),
    catchup=False,  # Unknown catchup, set to False
    tags=['data_quality', 'customer', 'scoring'],
) as dag:

    # Utility function to ensure processing directory exists
    def ensure_processing_dir():
        processing_dir = '/tmp/airflow_dq_processing'
        os.makedirs(processing_dir, exist_ok=True)
        return processing_dir

    # Step 1: generate_synthetic_data
    def generate_synthetic_data_func(num_rows=3500):
        processing_dir = ensure_processing_dir()
        output_path = os.path.join(processing_dir, 'raw_customers.parquet')
        
        # Generate synthetic customer data
        np.random.seed(42)
        n = num_rows
        
        # Create synthetic customer dataframe
        customer_ids = np.arange(1, n + 1)
        names = [f'Customer_{i}' for i in customer_ids]
        emails = [f'customer{i}@example.com' for i in customer_ids]
        ages = np.random.randint(18, 80, n)
        # Introduce some missing values
        ages[np.random.choice(n, size=int(n*0.05), replace=False)] = np.nan
        
        signup_dates = pd.date_range(start='2020-01-01', periods=n, freq='D').tolist()
        # Introduce some invalid dates
        signup_dates[np.random.choice(n, size=int(n*0.02), replace=False)] = pd.NaT
        
        purchase_counts = np.random.poisson(5, n)
        total_spent = np.random.exponential(100, n)
        
        df = pd.DataFrame({
            'customer_id': customer_ids,
            'name': names,
            'email': emails,
            'age': ages,
            'signup_date': signup_dates,
            'purchase_count': purchase_counts,
            'total_spent': total_spent
        })
        
        # Save to parquet
        df.to_parquet(output_path, index=False)
        print(f"Generated {num_rows} synthetic customer records to {output_path}")
        return output_path

    generate_synthetic_data = PythonOperator(
        task_id='generate_synthetic_data',
        python_callable=generate_synthetic_data_func,
        op_kwargs={'num_rows': 3500},
    )

    # Step 2: explore_raw_data
    def explore_raw_data_func():
        processing_dir = ensure_processing_dir()
        input_path = os.path.join(processing_dir, 'raw_customers.parquet')
        
        if not os.path.exists(input_path):
            raise FileNotFoundError(f"Raw data file not found: {input_path}")
        
        df = pd.read_parquet(input_path)
        
        # Perform exploratory analysis
        print("=== RAW DATA EXPLORATION ===")
        print(f"Shape: {df.shape}")
        print(f"Columns: {list(df.columns)}")
        print("\nData Types:")
        print(df.dtypes)
        print("\nMissing Values:")
        print(df.isnull().sum())
        print("\nSummary Statistics:")
        print(df.describe())
        print("\nFirst 5 rows:")
        print(df.head())
        print("=== END EXPLORATION ===")
        
        # No durable output, just logging

    explore_raw_data = PythonOperator(
        task_id='explore_raw_data',
        python_callable=explore_raw_data_func,
    )

    # Step 3: clean_data
    def clean_data_func():
        processing_dir = ensure_processing_dir()
        input_path = os.path.join(processing_dir, 'raw_customers.parquet')
        output_path = os.path.join(processing_dir, 'cleaned_customers.parquet')
        
        if not os.path.exists(input_path):
            raise FileNotFoundError(f"Raw data file not found: {input_path}")
        
        df = pd.read_parquet(input_path)
        
        # Cleaning steps
        # 1. Fill missing ages with median
        median_age = df['age'].median()
        df['age'] = df['age'].fillna(median_age)
        
        # 2. Fill missing signup dates with mode
        mode_signup = df['signup_date'].mode()[0]
        df['signup_date'] = df['signup_date'].fillna(mode_signup)
        
        # 3. Ensure age is integer
        df['age'] = df['age'].astype(int)
        
        # 4. Ensure purchase_count is integer
        df['purchase_count'] = df['purchase_count'].astype(int)
        
        # 5. Standardize email format (lowercase)
        df['email'] = df['email'].str.lower()
        
        # 6. Remove any duplicate customer_ids (shouldn't exist in synthetic data)
        df = df.drop_duplicates(subset=['customer_id'])
        
        # Save cleaned data
        df.to_parquet(output_path, index=False)
        print(f"Cleaned data saved to {output_path}")
        print(f"Cleaned shape: {df.shape}")
        return output_path

    clean_data = PythonOperator(
        task_id='clean_data',
        python_callable=clean_data_func,
    )

    # Step 4: calculate_quality_score
    def calculate_quality_score_func():
        processing_dir = ensure_processing_dir()
        input_path = os.path.join(processing_dir, 'cleaned_customers.parquet')
        
        if not os.path.exists(input_path):
            raise FileNotFoundError(f"Cleaned data file not found: {input_path}")
        
        df = pd.read_parquet(input_path)
        
        # Calculate data quality scores
        total_records = len(df)
        
        # Completeness score: percentage of non-null values across key columns
        key_columns = ['customer_id', 'name', 'email', 'age', 'signup_date']
        completeness_score = (df[key_columns].notnull().sum().sum() / 
                            (len(key_columns) * total_records)) * 100
        
        # Validity score: check valid formats/ranges
        # Valid email contains '@'
        valid_email_count = df['email'].str.contains('@', na=False).sum()
        # Age between 18 and 100
        valid_age_count = df['age'].between(18, 100).sum()
        # Purchase count non-negative
        valid_purchase_count = (df['purchase_count'] >= 0).sum()
        # Total spent non-negative
        valid_total_spent = (df['total_spent'] >= 0).sum()
        
        validity_score = ((valid_email_count + valid_age_count + 
                         valid_purchase_count + valid_total_spent) / 
                         (4 * total_records)) * 100
        
        # Consistency score: check internal consistency
        # If purchase_count > 0, total_spent should be > 0
        consistent_records = ((df['purchase_count'] > 0) & (df['total_spent'] > 0)).sum() + \
                            ((df['purchase_count'] == 0) & (df['total_spent'] == 0)).sum()
        consistency_score = (consistent_records / total_records) * 100
        
        dq_scores = {
            'completeness_score': round(completeness_score, 2),
            'validity_score': round(validity_score, 2),
            'consistency_score': round(consistency_score, 2),
            'overall_score': round((completeness_score + validity_score + consistency_score) / 3, 2),
            'total_records': total_records,
            'timestamp': datetime.now().isoformat()
        }
        
        print("=== DATA QUALITY SCORES ===")
        for key, value in dq_scores.items():
            print(f"{key}: {value}")
        print("=== END SCORES ===")
        
        return dq_scores

    calculate_quality_score = PythonOperator(
        task_id='calculate_quality_score',
        python_callable=calculate_quality_score_func,
    )

    # Step 5: feature_engineering
    def feature_engineering_func():
        processing_dir = ensure_processing_dir()
        input_path = os.path.join(processing_dir, 'cleaned_customers.parquet')
        output_path = os.path.join(processing_dir, 'final_customers.parquet')
        
        if not os.path.exists(input_path):
            raise FileNotFoundError(f"Cleaned data file not found: {input_path}")
        
        df = pd.read_parquet(input_path)
        
        # Feature engineering
        # 1. Customer tenure in days
        df['signup_date'] = pd.to_datetime(df['signup_date'])
        current_date = datetime.now()
        df['tenure_days'] = (current_date - df['signup_date']).dt.days
        
        # 2. Average purchase value
        df['avg_purchase_value'] = df.apply(
            lambda row: row['total_spent'] / row['purchase_count'] if row['purchase_count'] > 0 else 0,
            axis=1
        )
        
        # 3. Customer segment based on spending
        df['spending_segment'] = pd.cut(
            df['total_spent'],
            bins=[0, 50, 200, 500, float('inf')],
            labels=['low', 'medium', 'high', 'very_high']
        )
        
        # 4. Age group
        df['age_group'] = pd.cut(
            df['age'],
            bins=[0, 25, 35, 50, 65, 100],
            labels=['18-25', '26-35', '36-50', '51-65', '66+']
        )
        
        # 5. Purchase frequency score
        df['purchase_frequency_score'] = pd.qcut(
            df['purchase_count'],
            q=4,
            labels=['low', 'medium', 'high', 'very_high']
        )
        
        # Save final data with engineered features
        df.to_parquet(output_path, index=False)
        print(f"Feature-engineered data saved to {output_path}")
        print(f"Final shape: {df.shape}")
        print(f"New features added: {list(set(df.columns) - {'customer_id', 'name', 'email', 'age', 'signup_date', 'purchase_count', 'total_spent'})}")
        return output_path

    feature_engineering = PythonOperator(
        task_id='feature_engineering',
        python_callable=feature_engineering_func,
    )

    # Step 6: save_and_report
    def save_and_report_func(ti):
        processing_dir = ensure_processing_dir()
        
        # Get inputs from previous tasks
        dq_scores = ti.xcom_pull(task_ids='calculate_quality_score')
        final_data_path = os.path.join(processing_dir, 'final_customers.parquet')
        
        if not os.path.exists(final_data_path):
            raise FileNotFoundError(f"Final data file not found: {final_data_path}")
        
        # Load final data
        df_final = pd.read_parquet(final_data_path)
        
        # Save cleaned data as CSV (for compatibility)
        cleaned_data_path = os.path.join(processing_dir, 'cleaned_customers.parquet')
        if os.path.exists(cleaned_data_path):
            df_cleaned = pd.read_parquet(cleaned_data_path)
            csv_output_path = os.path.join(processing_dir, f'cleaned_customers_{datetime.now().strftime("%Y%m%d_%H%M%S")}.csv')
            df_cleaned.to_csv(csv_output_path, index=False)
            print(f"Cleaned data CSV saved to: {csv_output_path}")
        
        # Save data quality report
        report_path = os.path.join(processing_dir, f'dq_report_{datetime.now().strftime("%Y%m%d_%H%M%S")}.json')
        
        # Enhance report with final data statistics
        report_data = {
            'data_quality_scores': dq_scores,
            'final_data_statistics': {
                'total_records': len(df_final),
                'columns': list(df_final.columns),
                'data_types': {col: str(dtype) for col, dtype in df_final.dtypes.items()},
                'missing_values': df_final.isnull().sum().to_dict(),
                'engineered_features': list(set(df_final.columns) - {'customer_id', 'name', 'email', 'age', 'signup_date', 'purchase_count', 'total_spent'})
            },
            'generated_at': datetime.now().isoformat(),
            'pipeline_version': '1.0'
        }
        
        with open(report_path, 'w') as f:
            json.dump(report_data, f, indent=2)
        
        print(f"Data quality report saved to: {report_path}")
        print("=== PIPELINE COMPLETED SUCCESSFULLY ===")
        
        return report_path

    save_and_report = PythonOperator(
        task_id='save_and_report',
        python_callable=save_and_report_func,
    )

    # Define task dependencies
    generate_synthetic_data >> explore_raw_data
    generate_synthetic_data >> clean_data
    clean_data >> calculate_quality_score
    clean_data >> feature_engineering
    [calculate_quality_score, feature_engineering] >> save_and_report