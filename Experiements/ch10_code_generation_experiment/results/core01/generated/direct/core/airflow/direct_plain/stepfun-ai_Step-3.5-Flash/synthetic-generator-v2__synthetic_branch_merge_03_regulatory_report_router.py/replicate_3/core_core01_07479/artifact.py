from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.models import Variable
from datetime import datetime, timedelta
import csv
import logging
import os

default_args = {
    'retries': 2,
    'retry_delay': timedelta(minutes=5),
}

def read_csv(**context):
    """
    Read the financial transaction CSV file from the filesystem.
    Returns the processed CSV data as a list of dictionaries.
    """
    file_path = Variable.get(
        "financial_transaction_csv_file",
        default_var="/opt/airflow/data/financial_transactions.csv"
    )
    
    if not os.path.exists(file_path):
        raise FileNotFoundError(f"CSV file not found at {file_path}")
    
    data = []
    with open(file_path, 'r') as f:
        reader = csv.DictReader(f)
        for row in reader:
            data.append(row)
    
    logging.info(f"Read {len(data)} transactions from {file_path}")
    return data

def account_check(**context):
    """
    Determine routing based on transaction account type.
    Adds a 'report_type' field to each transaction: 'FATCA' for international, 'IRS' for domestic.
    """
    ti = context['ti']
    csv_data = ti.xcom_pull(task_ids='read_csv')
    
    if not csv_data:
        raise ValueError("No CSV data received from read_csv task")
    
    for row in csv_data:
        account_type = row.get('account_type', '').lower()
        if account_type == 'international':
            row['report_type'] = 'FATCA'
        elif account_type == 'domestic':
            row['report_type'] = 'IRS'
        else:
            row['report_type'] = 'UNKNOWN'
            logging.warning(f"Unknown account_type: {account_type}")
    
    routing_counts = {}
    for row in csv_data:
        rtype = row['report_type']
        routing_counts[rtype] = routing_counts.get(rtype, 0) + 1
    
    logging.info(f"Routing decision counts: {routing_counts}")
    return csv_data

def route_to_fatca(**context):
    """
    Generate FATCA reports for international accounts.
    Filters transactions with report_type='FATCA' and produces a report.
    """
    ti = context['ti']
    csv_data = ti.xcom_pull(task_ids='account_check')
    
    fatca_transactions = [row for row in csv_data if row.get('report_type') == 'FATCA']
    
    if not fatca_transactions:
        logging.warning("No FATCA transactions found")
        return []
    
    # In a real implementation, this would generate a report file or payload
    # for the FATCA regulatory system. Here we return the filtered data.
    logging.info(f"Generated FATCA report with {len(fatca_transactions)} transactions")
    return fatca_transactions

def route_to_irs(**context):
    """
    Generate IRS reports for domestic accounts.
    Filters transactions with report_type='IRS' and produces a report.
    """
    ti = context['ti']
    csv_data = ti.xcom_pull(task_ids='account_check')
    
    irs_transactions = [row for row in csv_data if row.get('report_type') == 'IRS']
    
    if not irs_transactions:
        logging.warning("No IRS transactions found")
        return []
    
    # In a real implementation, this would generate a report file or payload
    # for the IRS regulatory system. Here we return the filtered data.
    logging.info(f"Generated IRS report with {len(irs_transactions)} transactions")
    return irs_transactions

def archive_reports(**context):
    """
    Archive all generated regulatory reports to secure object storage.
    """
    ti = context['ti']
    fatca_report = ti.xcom_pull(task_ids='route_to_fatca') or []
    irs_report = ti.xcom_pull(task_ids='route_to_irs') or []
    
    archive_path = Variable.get(
        "secure_archive_location",
        default_var="/opt/airflow/archive"
    )
    
    os.makedirs(archive_path, exist_ok=True)
    
    # Simulate archiving by writing summary files
    fatca_count = len(fatca_report)
    irs_count = len(irs_report)
    
    fatca_summary = {
        'report_type': 'FATCA',
        'transaction_count': fatca_count,
        'archived_at': datetime.utcnow().isoformat()
    }
    
    irs_summary = {
        'report_type': 'IRS',
        'transaction_count': irs_count,
        'archived_at': datetime.utcnow().isoformat()
    }
    
    # In a real implementation, this would upload report files to object storage
    logging.info(
        f"Archived reports: {fatca_count} FATCA, {irs_count} IRS transactions to {archive_path}"
    )
    
    return {
        'fatca_archived': fatca_count,
        'irs_archived': irs_count,
        'archive_location': archive_path
    }

with DAG(
    'regulatory_report_router',
    schedule_interval='@daily',
    start_date=datetime(2024, 1, 1),
    catchup=False,
    default_args=default_args,
    description='Read financial transactions, route by account type to FATCA/IRS reports, and archive',
    tags=['finance', 'regulatory', 'branch_merge']
) as dag:
    
    read_csv_task = PythonOperator(
        task_id='read_csv',
        python_callable=read_csv,
    )
    
    account_check_task = PythonOperator(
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
    )
    
    read_csv_task >> account_check_task
    account_check_task >> [route_to_fatca_task, route_to_irs_task]
    [route_to_fatca_task, route_to_irs_task] >> archive_reports_task