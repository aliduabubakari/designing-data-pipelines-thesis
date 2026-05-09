from airflow import DAG
from airflow.operators.python import PythonOperator, BranchPythonOperator
from airflow.utils.dates import days_ago
from datetime import datetime, timedelta
import pandas as pd
import os

default_args = {
    'retries': 2,
    'retry_delay': timedelta(minutes=5),
}

def read_csv_function(**context):
    file_path = '/data/financial_transactions.csv'
    df = pd.read_csv(file_path)
    return df.to_json()

def account_check_branch_function(**context):
    json_data = context['ti'].xcom_pull(task_ids='read_csv')
    df = pd.read_json(json_data)
    first_account_type = df.iloc[0]['account_type']
    return f'route_to_{first_account_type}'

def route_to_fatca_function(**context):
    json_data = context['ti'].xcom_pull(task_ids='read_csv')
    df = pd.read_json(json_data)
    fatca_df = df[df['account_type'] == 'international']
    return fatca_df.to_csv(index=False)

def route_to_irs_function(**context):
    json_data = context['ti'].xcom_pull(task_ids='read_csv')
    df = pd.read_json(json_data)
    irs_df = df[df['account_type'] == 'domestic']
    return irs_df.to_csv(index=False)

def archive_reports_function(**context):
    fatca_report = context['ti'].xcom_pull(task_ids='route_to_fatca')
    irs_report = context['ti'].xcom_pull(task_ids='route_to_irs')
    reports = []
    if fatca_report:
        reports.append(('fatca', fatca_report))
    if irs_report:
        reports.append(('irs', irs_report))
    base_dir = '/archive/regulatory_reports'
    os.makedirs(base_dir, exist_ok=True)
    for report_type, report_content in reports:
        filename = f"{report_type}_report_{context['ds']}.csv"
        filepath = os.path.join(base_dir, filename)
        with open(filepath, 'w') as f:
            f.write(report_content)
    return f"Archived {len(reports)} reports."

with DAG(
    'regulatory_report_router',
    schedule_interval='@daily',
    start_date=datetime(2024, 1, 1),
    catchup=False,
    default_args=default_args,
    tags=['finance', 'regulatory'],
) as dag:

    read_csv = PythonOperator(
        task_id='read_csv',
        python_callable=read_csv_function,
    )

    account_check = BranchPythonOperator(
        task_id='account_check',
        python_callable=account_check_branch_function,
    )

    route_to_fatca = PythonOperator(
        task_id='route_to_fatca',
        python_callable=route_to_fatca_function,
    )

    route_to_irs = PythonOperator(
        task_id='route_to_irs',
        python_callable=route_to_irs_function,
    )

    archive_reports = PythonOperator(
        task_id='archive_reports',
        python_callable=archive_reports_function,
        trigger_rule='none_failed_min_one_success',
    )

    read_csv >> account_check
    account_check >> [route_to_fatca, route_to_irs]
    route_to_fatca >> archive_reports
    route_to_irs >> archive_reports