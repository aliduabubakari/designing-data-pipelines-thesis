import os
from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator, BranchPythonOperator


def read_csv_callable(**kwargs):
    csv_path = os.environ.get("CSV_FILE_PATH", "/tmp/transactions.csv")
    try:
        import pandas as pd
        df = pd.read_csv(csv_path)
        kwargs['ti'].xcom_push(key='csv_data', value=df.to_dict(orient='records'))
    except ImportError:
        import csv
        with open(csv_path, 'r') as f:
            reader = csv.DictReader(f)
            data = list(reader)
        kwargs['ti'].xcom_push(key='csv_data', value=data)
    return "csv_data_processed"


def account_check_callable(**kwargs):
    ti = kwargs['ti']
    csv_data = ti.xcom_pull(task_ids='read_csv', key='csv_data')
    if not csv_data:
        return 'route_to_irs'
    if any(row.get('account_type', '').lower() == 'international' for row in csv_data):
        return 'route_to_fatca'
    return 'route_to_irs'


def route_to_fatca_callable(**kwargs):
    ti = kwargs['ti']
    csv_data = ti.xcom_pull(task_ids='read_csv', key='csv_data') or []
    fatca_data = [row for row in csv_data if row.get('account_type', '').lower() == 'international']
    print(f"Generated FATCA report for {len(fatca_data)} transactions")
    ti.xcom_push(key='fatca_report', value=fatca_data)
    return "fatca_report_generated"


def route_to_irs_callable(**kwargs):
    ti = kwargs['ti']
    csv_data = ti.xcom_pull(task_ids='read_csv', key='csv_data') or []
    irs_data = [row for row in csv_data if row.get('account_type', '').lower() == 'domestic']
    print(f"Generated IRS report for {len(irs_data)} transactions")
    ti.xcom_push(key='irs_report', value=irs_data)
    return "irs_report_generated"


def archive_reports_callable(**kwargs):
    ti = kwargs['ti']
    fatca_report = ti.xcom_pull(task_ids='route_to_fatca', key='fatca_report') or []
    irs_report = ti.xcom_pull(task_ids='route_to_irs', key='irs_report') or []
    print(f"Archiving FATCA report ({len(fatca_report)} records) and IRS report ({len(irs_report)} records)")
    return "reports_archived"


default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 2,
    'retry_delay': timedelta(minutes=5),
}

with DAG(
    dag_id='regulatory_report_router',
    schedule_interval='@daily',
    start_date=datetime(2024, 1, 1),
    catchup=False,
    default_args=default_args,
    tags=['finance', 'regulatory'],
) as dag:
    read_csv_task = PythonOperator(
        task_id='read_csv',
        python_callable=read_csv_callable,
    )

    account_check_task = BranchPythonOperator(
        task_id='account_check',
        python_callable=account_check_callable,
    )

    route_to_fatca_task = PythonOperator(
        task_id='route_to_fatca',
        python_callable=route_to_fatca_callable,
    )

    route_to_irs_task = PythonOperator(
        task_id='route_to_irs',
        python_callable=route_to_irs_callable,
    )

    archive_reports_task = PythonOperator(
        task_id='archive_reports',
        python_callable=archive_reports_callable,
        trigger_rule='none_failed_min_one_success',
    )

    read_csv_task >> account_check_task
    account_check_task >> [route_to_fatca_task, route_to_irs_task]
    route_to_fatca_task >> archive_reports_task
    route_to_irs_task >> archive_reports_task