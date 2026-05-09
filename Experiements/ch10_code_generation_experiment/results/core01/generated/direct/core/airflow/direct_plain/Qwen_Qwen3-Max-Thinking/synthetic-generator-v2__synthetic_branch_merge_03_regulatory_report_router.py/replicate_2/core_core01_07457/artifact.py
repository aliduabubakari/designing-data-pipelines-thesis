from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.branch import BranchPythonOperator
from airflow.models import Variable


default_args = {
    'owner': 'finance_team',
    'retries': 2,
    'retry_delay': timedelta(minutes=5),
    'start_date': datetime(2024, 1, 1),
}

def read_csv(**context):
    # Simulate reading CSV from filesystem
    # In real use, this would read from a known path, e.g., Variable or config
    csv_path = Variable.get("financial_csv_path", default_var="/data/transactions.csv")
    # For demo, we just push mock data
    csv_data = [
        {"transaction_id": "txn_001", "account_type": "domestic", "amount": 1000},
        {"transaction_id": "txn_002", "account_type": "international", "amount": 2000},
    ]
    context['ti'].xcom_push(key='csv_data_processed', value=csv_data)


def account_check(**context):
    csv_data = context['ti'].xcom_pull(task_ids='read_csv', key='csv_data_processed')
    has_domestic = any(row['account_type'] == 'domestic' for row in csv_data)
    has_international = any(row['account_type'] == 'international' for row in csv_data)

    branches = []
    if has_international:
        branches.append('route_to_fatca')
    if has_domestic:
        branches.append('route_to_irs')
    return branches


def route_to_fatca(**context):
    csv_data = context['ti'].xcom_pull(task_ids='read_csv', key='csv_data_processed')
    fatca_data = [row for row in csv_data if row['account_type'] == 'international']
    # Simulate report generation
    context['ti'].xcom_push(key='fatca_report_generated', value=fatca_data)


def route_to_irs(**context):
    csv_data = context['ti'].xcom_pull(task_ids='read_csv', key='csv_data_processed')
    irs_data = [row for row in csv_data if row['account_type'] == 'domestic']
    # Simulate report generation
    context['ti'].xcom_push(key='irs_report_generated', value=irs_data)


def archive_reports(**context):
    fatca_report = context['ti'].xcom_pull(task_ids='route_to_fatca', key='fatca_report_generated')
    irs_report = context['ti'].xcom_pull(task_ids='route_to_irs', key='irs_report_generated')
    # In real use, upload to object storage
    # Here we just confirm both exist or are empty lists
    reports = {
        'fatca': fatca_report or [],
        'irs': irs_report or []
    }
    # Simulate archiving
    context['ti'].xcom_push(key='reports_archived', value=True)


with DAG(
    dag_id='regulatory_report_router',
    schedule_interval='@daily',
    catchup=False,
    default_args=default_args,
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

    archive_reports_task = PythonOperator(
        task_id='archive_reports',
        python_callable=archive_reports,
        trigger_rule='none_failed_or_skipped'  # Proceed even if one branch was skipped
    )

    read_csv_task >> account_check_task
    account_check_task >> [route_to_fatca_task, route_to_irs_task]
    [route_to_fatca_task, route_to_irs_task] >> archive_reports_task