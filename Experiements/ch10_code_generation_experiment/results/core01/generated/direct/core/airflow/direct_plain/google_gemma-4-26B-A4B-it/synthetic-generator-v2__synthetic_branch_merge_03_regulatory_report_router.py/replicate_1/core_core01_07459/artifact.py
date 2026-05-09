from datetime import datetime, timedelta
import pandas as pd
import io

from airflow import DAG
from airflow.operators.python import PythonOperator, BranchPythonOperator
from airflow.operators.empty import EmptyOperator

# Default arguments as per pipeline description
DEFAULT_ARGS = {
    'owner': 'finance_data_eng',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 2,
    'retry_delay': timedelta(minutes=5),
}

def read_csv_func(**kwargs):
    """
    Simulates reading a financial transaction CSV file.
    In a real scenario, this would use an S3Hook or FileSystem access.
    """
    # Mocking CSV content: account_type can be 'international' or 'domestic'
    csv_content = """transaction_id,amount,account_type
1,1000.0,international
2,500.0,domestic
3,2500.0,international
4,150.0,domestic
"""
    df = pd.read_csv(io.StringIO(csv_content))
    # Push to XCom for downstream tasks
    kwargs['ti'].xcom_push(key='csv_data_processed', value=df.to_json())
    print("Successfully read financial transaction CSV.")

def account_check_func(**kwargs):
    """
    Determines routing based on the transaction account type.
    Returns the task_id of the next step.
    """
    ti = kwargs['ti']
    json_data = ti.xcom_pull(key='csv_data_processed', task_ids='read_csv')
    df = pd.read_json(io.StringIO(json_data))
    
    account_types = df['account_type'].unique()
    
    # Logic: If any international accounts exist, we route to FATCA.
    # If only domestic, we route to IRS. 
    # For this branch_merge pattern, we check if we need to trigger both or one.
    # However, the topology implies a single branch decision.
    # We will branch based on the presence of 'international' vs 'domestic'.
    
    if 'international' in account_types:
        print("Routing to FATCA due to international accounts found.")
        return 'route_to_fatca'
    else:
        print("Routing to IRS due to domestic accounts only.")
        return 'route_to_irs'

def route_to_fatca_func(**kwargs):
    """Produces FATCA reports for international accounts."""
    ti = kwargs['ti']
    json_data = ti.xcom_pull(key='csv_data_processed', task_ids='read_csv')
    df = pd.read_json(io.StringIO(json_data))
    fatca_df = df[df['account_type'] == 'international']
    
    ti.xcom_push(key='fatca_report_generated', value=fatca_df.to_json())
    print(f"FATCA report generated with {len(fatca_df)} records.")

def route_to_irs_func(**kwargs):
    """Produces IRS reports for domestic accounts."""
    ti = kwargs['ti']
    json_data = ti.xcom_pull(key='csv_data_processed', task_ids='read_csv')
    df = pd.read_json(io.StringIO(json_data))
    irs_df = df[df['account_type'] == 'domestic']
    
    ti.xcom_push(key='irs_report_generated', value=irs_df.to_json())
    print(f"IRS report generated with {len(irs_df)} records.")

def archive_reports_func(**kwargs):
    """Archives all generated regulatory reports to object storage."""
    ti = kwargs['ti']
    # We use trigger_rule='none_failed_min_one_success' in the DAG definition 
    # to ensure this runs even if only one branch was taken.
    
    fatca_data = ti.xcom_pull(key='fatca_report_generated', task_ids='route_to_fatca')
    irs_data = ti.xcom_pull(key='irs_report_generated', task_ids='route_to_irs')
    
    print("Archiving reports to secure object storage...")
    if fatca_data:
        print("Archiving FATCA report.")
    if irs_data:
        print("Archiving IRS report.")
    
    print("Reports archived successfully.")

with DAG(
    dag_id='synthetic-generator-v2__synthetic_branch_merge_03_regulatory_report_router',
    default_args=DEFAULT_ARGS,
    description='Read financial transaction CSV, route by account type, and archive reports',
    schedule_interval='@daily',
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=['finance', 'regulatory', 'batch'],
) as dag:

    read_csv = PythonOperator(
        task_id='read_csv',
        python_callable=read_csv_func,
    )

    account_check = BranchPythonOperator(
        task_id='account_check',
        python_callable=account_check_func,
    )

    route_to_fatca = PythonOperator(
        task_id='route_to_fatca',
        python_callable=route_to_fatca_func,
    )

    route_to_irs = PythonOperator(
        task_id='route_to_irs',
        python_callable=route_to_irs_func,
    )

    # archive_reports must run regardless of which branch was taken.
    # trigger_rule='none_failed_min_one_success' allows it to run if 
    # one branch succeeds and the other is skipped.
    archive_reports = PythonOperator(
        task_id='archive_reports',
        python_callable=archive_reports_func,
        trigger_rule='none_failed_min_one_success'
    )

    # Define Dependencies
    read_csv >> account_check
    account_check >> [route_to_fatca, route_to_irs]
    route_to_fatca >> archive_reports
    route_to_irs >> archive_reports