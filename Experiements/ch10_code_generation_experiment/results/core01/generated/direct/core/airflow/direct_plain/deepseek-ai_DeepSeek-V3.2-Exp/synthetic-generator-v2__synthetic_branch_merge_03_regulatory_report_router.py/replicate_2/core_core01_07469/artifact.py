import json
from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator, BranchPythonOperator
from airflow.operators.dummy import DummyOperator
from airflow.utils.task_group import TaskGroup
from airflow.models import Variable
from typing import Any, Dict, List

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'start_date': datetime(2024, 1, 1),
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 2,
    'retry_delay': timedelta(minutes=5),
}

def read_csv(**context) -> List[Dict[str, Any]]:
    """
    Simulate reading a financial transaction CSV file.
    Returns a list of dictionaries representing transaction rows.
    """
    # In a real scenario, you would read from a file path, e.g., from Variable or XCom.
    # For demonstration, we generate synthetic data.
    csv_data = [
        {'transaction_id': 'T001', 'account_type': 'international', 'amount': 1000.0},
        {'transaction_id': 'T002', 'account_type': 'domestic', 'amount': 500.0},
        {'transaction_id': 'T003', 'account_type': 'international', 'amount': 750.0},
    ]
    # Push to XCom for downstream tasks
    context['ti'].xcom_push(key='csv_data_processed', value=csv_data)
    return csv_data

def account_check(**context) -> str:
    """
    Determine routing based on transaction account types.
    Returns the branch to follow: 'route_to_fatca' or 'route_to_irs'.
    """
    csv_data = context['ti'].xcom_pull(key='csv_data_processed', task_ids='read_csv')
    # Simple logic: if any international account exists, route to FATCA, else IRS.
    # This is a simplified example; adjust based on actual business logic.
    for transaction in csv_data:
        if transaction.get('account_type') == 'international':
            context['ti'].xcom_push(key='routing_decision', value='route_to_fatca')
            return 'route_to_fatca'
    context['ti'].xcom_push(key='routing_decision', value='route_to_irs')
    return 'route_to_irs'

def route_to_fatca(**context) -> str:
    """
    Produce FATCA reports for international accounts.
    """
    csv_data = context['ti'].xcom_pull(key='csv_data_processed', task_ids='read_csv')
    # Filter international transactions
    international_txns = [txn for txn in csv_data if txn.get('account_type') == 'international']
    # Simulate report generation
    report = {
        'report_type': 'FATCA',
        'transactions': international_txns,
        'generated_at': datetime.now().isoformat(),
    }
    context['ti'].xcom_push(key='fatca_report_generated', value=report)
    return f"Generated FATCA report with {len(international_txns)} transactions."

def route_to_irs(**context) -> str:
    """
    Produce IRS reports for domestic accounts.
    """
    csv_data = context['ti'].xcom_pull(key='csv_data_processed', task_ids='read_csv')
    # Filter domestic transactions
    domestic_txns = [txn for txn in csv_data if txn.get('account_type') == 'domestic']
    # Simulate report generation
    report = {
        'report_type': 'IRS',
        'transactions': domestic_txns,
        'generated_at': datetime.now().isoformat(),
    }
    context['ti'].xcom_push(key='irs_report_generated', value=report)
    return f"Generated IRS report with {len(domestic_txns)} transactions."

def archive_reports(**context) -> str:
    """
    Archive all generated regulatory reports.
    """
    fatca_report = context['ti'].xcom_pull(key='fatca_report_generated', task_ids='route_to_fatca')
    irs_report = context['ti'].xcom_pull(key='irs_report_generated', task_ids='route_to_irs')
    # Simulate archiving to object storage
    archive_data = {
        'fatca_report': fatca_report,
        'irs_report': irs_report,
        'archived_at': datetime.now().isoformat(),
    }
    context['ti'].xcom_push(key='reports_archived', value=archive_data)
    return "Reports archived successfully."

with DAG(
    dag_id='regulatory_report_router',
    default_args=default_args,
    description='Route financial transactions to FATCA or IRS reporting and archive reports.',
    schedule_interval='@daily',
    catchup=False,
    tags=['finance', 'regulatory', 'branch_merge'],
) as dag:

    start = DummyOperator(task_id='start')
    end = DummyOperator(task_id='end')

    read_csv_task = PythonOperator(
        task_id='read_csv',
        python_callable=read_csv,
        retries=2,
        retry_delay=timedelta(minutes=5),
    )

    account_check_task = BranchPythonOperator(
        task_id='account_check',
        python_callable=account_check,
        retries=2,
        retry_delay=timedelta(minutes=5),
    )

    route_to_fatca_task = PythonOperator(
        task_id='route_to_fatca',
        python_callable=route_to_fatca,
        retries=2,
        retry_delay=timedelta(minutes=5),
    )

    route_to_irs_task = PythonOperator(
        task_id='route_to_irs',
        python_callable=route_to_irs,
        retries=2,
        retry_delay=timedelta(minutes=5),
    )

    archive_reports_task = PythonOperator(
        task_id='archive_reports',
        python_callable=archive_reports,
        retries=2,
        retry_delay=timedelta(minutes=5),
    )

    # Define dependencies
    start >> read_csv_task >> account_check_task
    account_check_task >> [route_to_fatca_task, route_to_irs_task]
    [route_to_fatca_task, route_to_irs_task] >> archive_reports_task >> end