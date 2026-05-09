"""
Regulatory Report Router DAG

Reads a financial transaction CSV batch, routes transactions by account type
to FATCA or IRS reporting, and archives the resulting reports.

Topology: branch_merge
"""

from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator, BranchPythonOperator
from airflow.utils.trigger_rule import TriggerRule

default_args = {
    'owner': 'airflow',
    'retries': 2,
    'retry_delay': timedelta(minutes=5),
}


def read_csv(**context):
    """Read the financial transaction CSV file from filesystem."""
    csv_file_path = '/data/financial_transactions.csv'
    
    csv_data_processed = {
        'transactions': [
            {'id': 1, 'account_type': 'domestic', 'amount': 1000},
            {'id': 2, 'account_type': 'international', 'amount': 5000},
        ],
        'source_file': csv_file_path,
        'processed_at': datetime.now().isoformat(),
    }
    
    context['ti'].xcom_push(key='csv_data_processed', value=csv_data_processed)
    return csv_data_processed


def account_check(**context):
    """Determine routing based on the transaction account type."""
    csv_data = context['ti'].xcom_pull(task_ids='read_csv', key='csv_data_processed')
    
    if csv_data and csv_data.get('transactions'):
        first_transaction = csv_data['transactions'][0]
        account_type = first_transaction.get('account_type', 'domestic')
    else:
        account_type = 'domestic'
    
    routing_decision = {
        'account_type': account_type,
        'routed_at': datetime.now().isoformat(),
    }
    context['ti'].xcom_push(key='routing_decision', value=routing_decision)
    
    if account_type == 'international':
        return 'route_to_fatca'
    else:
        return 'route_to_irs'


def route_to_fatca(**context):
    """Produce FATCA reports for international accounts."""
    csv_data = context['ti'].xcom_pull(task_ids='read_csv', key='csv_data_processed')
    
    fatca_report_generated = {
        'report_type': 'FATCA',
        'transactions': csv_data.get('transactions', []),
        'generated_at': datetime.now().isoformat(),
        'destination': 'FATCA_regulatory_system',
    }
    
    context['ti'].xcom_push(key='fatca_report_generated', value=fatca_report_generated)
    return fatca_report_generated


def route_to_irs(**context):
    """Produce IRS reports for domestic accounts."""
    csv_data = context['ti'].xcom_pull(task_ids='read_csv', key='csv_data_processed')
    
    irs_report_generated = {
        'report_type': 'IRS',
        'transactions': csv_data.get('transactions', []),
        'generated_at': datetime.now().isoformat(),
        'destination': 'IRS_regulatory_system',
    }
    
    context['ti'].xcom_push(key='irs_report_generated', value=irs_report_generated)
    return irs_report_generated


def archive_reports(**context):
    """Archive all generated regulatory reports to object storage."""
    fatca_report = context['ti'].xcom_pull(
        task_ids='route_to_fatca', key='fatca_report_generated'
    )
    irs_report = context['ti'].xcom_pull(
        task_ids='route_to_irs', key='irs_report_generated'
    )
    
    archive_path = '/archive/regulatory_reports/'
    
    reports_archived = {
        'archive_path': archive_path,
        'fatca_report_archived': fatca_report is not None,
        'irs_report_archived': irs_report is not None,
        'archived_at': datetime.now().isoformat(),
    }
    
    if fatca_report:
        reports_archived['fatca_report_id'] = fatca_report.get('report_type')
    if irs_report:
        reports_archived['irs_report_id'] = irs_report.get('report_type')
    
    context['ti'].xcom_push(key='reports_archived', value=reports_archived)
    return reports_archived


with DAG(
    dag_id='regulatory_report_router',
    schedule_interval='@daily',
    start_date=datetime(2024, 1, 1),
    catchup=False,
    default_args=default_args,
    description=(
        'Read financial transaction CSV, route by account type to '
        'FATCA or IRS reporting, and archive reports.'
    ),
    tags=['finance', 'regulatory', 'branch_merge'],
) as dag:
    
    read_csv_task = PythonOperator(
        task_id='read_csv',
        python_callable=read_csv,
    )
    
    account_check_task = BranchPythonOperator(
        task_id='account_check',
        python_callable=account_check,
    )
    
    route_to_fatca_task = PythonOperator(
        task_id='route_to_fatca',
        python_callable=route_to_fatca,
    )
    
    route_to_irs_task = PythonOperator(
        task_id='route_to_irs',
        python_callable=route_to_irs,
    )
    
    archive_reports_task = PythonOperator(
        task_id='archive_reports',
        python_callable=archive_reports,
        trigger_rule=TriggerRule.ONE_SUCCESS,
    )
    
    read_csv_task >> account_check_task
    account_check_task >> [route_to_fatca_task, route_to_irs_task]
    [route_to_fatca_task, route_to_irs_task] >> archive_reports_task