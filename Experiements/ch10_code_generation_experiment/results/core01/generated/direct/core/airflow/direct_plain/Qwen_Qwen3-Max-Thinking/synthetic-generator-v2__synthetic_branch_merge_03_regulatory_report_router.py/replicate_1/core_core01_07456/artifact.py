from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator, BranchPythonOperator
from airflow.operators.dummy import DummyOperator

default_args = {
    'owner': 'finance-team',
    'retries': 2,
    'retry_delay': timedelta(minutes=5),
    'start_date': datetime(2024, 1, 1),
}

def read_csv(**context):
    # Simulate reading CSV and pushing processed data to XCom
    csv_data = {
        'transactions': [
            {'id': 'txn1', 'account_type': 'domestic', 'amount': 1000},
            {'id': 'txn2', 'account_type': 'international', 'amount': 2000},
        ]
    }
    context['ti'].xcom_push(key='csv_data_processed', value=csv_data)
    return 'account_check'

def account_check(**context):
    csv_data = context['ti'].xcom_pull(key='csv_data_processed', task_ids='read_csv')
    has_domestic = any(t['account_type'] == 'domestic' for t in csv_data['transactions'])
    has_international = any(t['account_type'] == 'international' for t in csv_data['transactions'])

    next_tasks = []
    if has_international:
        next_tasks.append('route_to_fatca')
    if has_domestic:
        next_tasks.append('route_to_irs')
    
    if not next_tasks:
        return 'no_routing_needed'
    return next_tasks

def route_to_fatca(**context):
    csv_data = context['ti'].xcom_pull(key='csv_data_processed', task_ids='read_csv')
    # Simulate FATCA report generation
    fatca_report = {
        'report_type': 'FATCA',
        'transactions': [t for t in csv_data['transactions'] if t['account_type'] == 'international']
    }
    context['ti'].xcom_push(key='fatca_report_generated', value=fatca_report)

def route_to_irs(**context):
    csv_data = context['ti'].xcom_pull(key='csv_data_processed', task_ids='read_csv')
    # Simulate IRS report generation
    irs_report = {
        'report_type': 'IRS',
        'transactions': [t for t in csv_data['transactions'] if t['account_type'] == 'domestic']
    }
    context['ti'].xcom_push(key='irs_report_generated', value=irs_report)

def archive_reports(**context):
    fatca_report = context['ti'].xcom_pull(key='fatca_report_generated', task_ids='route_to_fatca')
    irs_report = context['ti'].xcom_pull(key='irs_report_generated', task_ids='route_to_irs')
    
    # Simulate archiving both reports
    archive_summary = {
        'archived_reports': []
    }
    if fatca_report:
        archive_summary['archived_reports'].append('FATCA')
    if irs_report:
        archive_summary['archived_reports'].append('IRS')
    
    context['ti'].xcom_push(key='reports_archived', value=archive_summary)

with DAG(
    dag_id='regulatory_report_router',
    schedule_interval='@daily',
    catchup=False,
    default_args=default_args,
    description='Route financial transactions to FATCA or IRS reporting and archive results',
    tags=['finance', 'regulatory']
) as dag:

    read_csv_task = PythonOperator(
        task_id='read_csv',
        python_callable=read_csv
    )

    account_check_task = BranchPythonOperator(
        task_id='account_check',
        python_callable=account_check
    )

    route_to_fatca_task = PythonOperator(
        task_id='route_to_fatca',
        python_callable=route_to_fatca
    )

    route_to_irs_task = PythonOperator(
        task_id='route_to_irs',
        python_callable=route_to_irs
    )

    no_routing_needed = DummyOperator(task_id='no_routing_needed')

    archive_reports_task = PythonOperator(
        task_id='archive_reports',
        python_callable=archive_reports,
        trigger_rule='none_failed_or_skipped'
    )

    read_csv_task >> account_check_task
    account_check_task >> [route_to_fatca_task, route_to_irs_task, no_routing_needed]
    route_to_fatca_task >> archive_reports_task
    route_to_irs_task >> archive_reports_task
    no_routing_needed >> archive_reports_task