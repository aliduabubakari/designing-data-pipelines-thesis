from datetime import datetime, timedelta
import pandas as pd
import logging

from airflow import DAG
from airflow.operators.python import PythonOperator, BranchPythonOperator
from airflow.utils.trigger_rule import TriggerRule

# Default arguments for the DAG
default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'start_date': datetime(2024, 1, 1),
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 2,
    'retry_delay': timedelta(minutes=5),
}

def read_csv_func(**kwargs):
    """
    Objective: Read the financial transaction CSV file.
    Integration: filesystem
    """
    logging.info("Reading financial transaction CSV file...")
    # Mocking the reading of a CSV file
    # In a real scenario, this would be: df = pd.read_csv('/path/to/transactions.csv')
    data = {
        'transaction_id': [1, 2, 3],
        'account_type': ['international', 'domestic', 'international'],
        'amount': [1000, 500, 2000]
    }
    df = pd.DataFrame(data)
    logging.info(f"Processed CSV data: {df.to_dict()}")
    return df.to_dict()

def account_check_func(**kwargs):
    """
    Objective: Determine routing based on the transaction account type.
    Mechanism: BranchPythonOperator
    """
    ti = kwargs['ti']
    csv_data = ti.xcom_pull(task_ids='read_csv')
    
    if not csv_data:
        raise ValueError("No data received from read_csv")

    # Logic: If any international accounts exist, route to FATCA, otherwise IRS.
    # In a real scenario, this might split the data and trigger both, 
    # but BranchPythonOperator requires returning the task_id(s) to execute.
    account_types = [row['account_type'] for row in csv_data['transaction_id']] # Simplified access
    # For the sake of this router logic, we check if 'international' is present
    # To allow both to run if both types exist, we return a list.
    
    # Mocking a decision: if 'international' in data, go to FATCA, else IRS.
    # To demonstrate branching, we'll check the first record's type.
    first_account_type = csv_data['account_type'][0] if 'account_type' in csv_data else 'domestic'
    
    if first_account_type == 'international':
        logging.info("Routing to FATCA")
        return 'route_to_fatca'
    else:
        logging.info("Routing to IRS")
        return 'route_to_irs'

def route_to_fatca_func(**kwargs):
    """
    Objective: Produce FATCA reports for international accounts.
    Integration: FATCA regulatory system
    """
    logging.info("Generating FATCA reports for international accounts...")
    return "fatca_report_generated_v1.pdf"

def route_to_irs_func(**kwargs):
    """
    Objective: Produce IRS reports for domestic accounts.
    Integration: IRS regulatory system
    """
    logging.info("Generating IRS reports for domestic accounts...")
    return "irs_report_generated_v1.pdf"

def archive_reports_func(**kwargs):
    """
    Objective: Archive all generated regulatory reports.
    Integration: object storage
    """
    ti = kwargs['ti']
    # Pull results from both potential branches
    fatca_report = ti.xcom_pull(task_ids='route_to_fatca')
    irs_report = ti.xcom_pull(task_ids='route_to_irs')
    
    reports = [r for r in [fatca_report, irs_report] if r]
    logging.info(f"Archiving reports to object storage: {reports}")
    return "reports_archived_successfully"

with DAG(
    dag_id='synthetic-generator-v2__synthetic_branch_merge_03_regulatory_report_router',
    model_name='regulatory_report_router',
    default_args=default_args,
    description='Read financial transaction CSV, route by account type, and archive reports',
    schedule_interval='@daily',
    catchup=False,
    tags=['finance', 'regulatory'],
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

    archive_reports = PythonOperator(
        task_id='archive_reports',
        python_callable=archive_reports_func,
        # TriggerRule.NONE_FAILED_MIN_ONE_SUCCESS ensures it runs if either branch succeeded
        trigger_rule=TriggerRule.NONE_FAILED_MIN_ONE_SUCCESS,
    )

    # Topology: read_csv -> account_check -> (route_to_fatca | route_to_irs) -> archive_reports
    read_csv >> account_check
    account_check >> [route_to_fatca, route_to_irs]
    route_to_fatca >> archive_reports
    route_to_irs >> archive_reports