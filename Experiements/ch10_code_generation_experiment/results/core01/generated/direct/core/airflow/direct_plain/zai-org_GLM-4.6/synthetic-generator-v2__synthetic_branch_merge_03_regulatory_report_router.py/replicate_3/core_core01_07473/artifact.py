from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator, BranchPythonOperator
from airflow.models.xcom import XCom
import pandas as pd
import logging
import os
import json

# Default arguments
default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'start_date': datetime(2024, 1, 1),
    'retries': 2,
    'retry_delay': timedelta(minutes=5),
    'email_on_failure': False,
    'email_on_retry': False,
}

# Create DAG
dag = DAG(
    'regulatory_report_router',
    default_args=default_args,
    description='Read financial transaction CSV, route by account type to FATCA or IRS reporting, and archive reports',
    schedule_interval='@daily',
    catchup=False,
    tags=['finance', 'regulatory', 'batch'],
)

def read_csv_file(**context):
    """Read the financial transaction CSV file."""
    # Simulate reading CSV file - in production, this would read from actual filesystem
    csv_path = '/tmp/financial_transactions.csv'
    
    # Create sample data if file doesn't exist
    if not os.path.exists(csv_path):
        sample_data = {
            'transaction_id': [1, 2, 3, 4, 5],
            'account_type': ['domestic', 'international', 'domestic', 'international', 'domestic'],
            'amount': [1000, 5000, 2000, 3000, 1500],
            'date': ['2024-01-01', '2024-01-01', '2024-01-01', '2024-01-01', '2024-01-01']
        }
        df = pd.DataFrame(sample_data)
        df.to_csv(csv_path, index=False)
        logging.info(f"Created sample CSV file at {csv_path}")
    
    # Read the CSV file
    df = pd.read_csv(csv_path)
    logging.info(f"Read {len(df)} transactions from CSV")
    
    # Push processed data to XCom
    context['task_instance'].xcom_push(key='csv_data_processed', value=df.to_dict('records'))
    
    return f"Processed {len(df)} transactions"

def check_account_type(**context):
    """Determine routing based on the transaction account type."""
    # Get processed data from XCom
    csv_data = context['task_instance'].xcom_pull(task_ids='read_csv', key='csv_data_processed')
    
    if not csv_data:
        logging.error("No CSV data found")
        return None
    
    # Check if there are any international accounts
    has_international = any(record['account_type'] == 'international' for record in csv_data)
    has_domestic = any(record['account_type'] == 'domestic' for record in csv_data)
    
    logging.info(f"Account types found - International: {has_international}, Domestic: {has_domestic}")
    
    # Store routing decision in XCom
    routing_decision = {
        'has_international': has_international,
        'has_domestic': has_domestic
    }
    context['task_instance'].xcom_push(key='routing_decision', value=routing_decision)
    
    # Determine which branches to follow
    branches = []
    if has_international:
        branches.append('route_to_fatca')
    if has_domestic:
        branches.append('route_to_irs')
    
    return branches

def generate_fatca_report(**context):
    """Produce FATCA reports for international accounts."""
    # Get processed data from XCom
    csv_data = context['task_instance'].xcom_pull(task_ids='read_csv', key='csv_data_processed')
    
    # Filter international accounts
    international_accounts = [record for record in csv_data if record['account_type'] == 'international']
    
    if not international_accounts:
        logging.warning("No international accounts found for FATCA reporting")
        return "No FATCA report generated"
    
    # Generate FATCA report (simplified)
    fatca_report = {
        'report_type': 'FATCA',
        'generated_at': datetime.now().isoformat(),
        'transactions': international_accounts,
        'total_amount': sum(record['amount'] for record in international_accounts)
    }
    
    # Simulate sending to FATCA system
    logging.info(f"Generated FATCA report for {len(international_accounts)} international transactions")
    logging.info(f"Total amount: ${fatca_report['total_amount']}")
    
    # Push report to XCom
    context['task_instance'].xcom_push(key='fatca_report_generated', value=fatca_report)
    
    return f"FATCA report generated for {len(international_accounts)} transactions"

def generate_irs_report(**context):
    """Produce IRS reports for domestic accounts."""
    # Get processed data from XCom
    csv_data = context['task_instance'].xcom_pull(task_ids='read_csv', key='csv_data_processed')
    
    # Filter domestic accounts
    domestic_accounts = [record for record in csv_data if record['account_type'] == 'domestic']
    
    if not domestic_accounts:
        logging.warning("No domestic accounts found for IRS reporting")
        return "No IRS report generated"
    
    # Generate IRS report (simplified)
    irs_report = {
        'report_type': 'IRS',
        'generated_at': datetime.now().isoformat(),
        'transactions': domestic_accounts,
        'total_amount': sum(record['amount'] for record in domestic_accounts)
    }
    
    # Simulate sending to IRS system
    logging.info(f"Generated IRS report for {len(domestic_accounts)} domestic transactions")
    logging.info(f"Total amount: ${irs_report['total_amount']}")
    
    # Push report to XCom
    context['task_instance'].xcom_push(key='irs_report_generated', value=irs_report)
    
    return f"IRS report generated for {len(domestic_accounts)} transactions"

def archive_all_reports(**context):
    """Archive all generated regulatory reports."""
    # Get reports from XCom
    fatca_report = context['task_instance'].xcom_pull(task_ids='route_to_fatca', key='fatca_report_generated')
    irs_report = context['task_instance'].xcom_pull(task_ids='route_to_irs', key='irs_report_generated')
    
    archived_reports = []
    
    if fatca_report:
        # Archive FATCA report
        archive_path = f"/archive/fatca_report_{datetime.now().strftime('%Y%m%d_%H%M%S')}.json"
        with open(archive_path, 'w') as f:
            json.dump(fatca_report, f, indent=2)
        archived_reports.append(archive_path)
        logging.info(f"Archived FATCA report to {archive_path}")
    
    if irs_report:
        # Archive IRS report
        archive_path = f"/archive/irs_report_{datetime.now().strftime('%Y%m%d_%H%M%S')}.json"
        with open(archive_path, 'w') as f:
            json.dump(irs_report, f, indent=2)
        archived_reports.append(archive_path)
        logging.info(f"Archived IRS report to {archive_path}")
    
    if not archived_reports:
        logging.warning("No reports to archive")
        return "No reports archived"
    
    # Push archive confirmation to XCom
    context['task_instance'].xcom_push(key='reports_archived', value=archived_reports)
    
    return f"Archived {len(archived_reports)} reports"

# Define tasks
read_csv_task = PythonOperator(
    task_id='read_csv',
    python_callable=read_csv_file,
    dag=dag,
)

account_check_task = BranchPythonOperator(
    task_id='account_check',
    python_callable=check_account_type,
    dag=dag,
)

route_to_fatca_task = PythonOperator(
    task_id='route_to_fatca',
    python_callable=generate_fatca_report,
    dag=dag,
)

route_to_irs_task = PythonOperator(
    task_id='route_to_irs',
    python_callable=generate_irs_report,
    dag=dag,
)

archive_reports_task = PythonOperator(
    task_id='archive_reports',
    python_callable=archive_all_reports,
    dag=dag,
    trigger_rule='none_failed_min_one_success',
)

# Set up dependencies
read_csv_task >> account_check_task
account_check_task >> [route_to_fatca_task, route_to_irs_task]
route_to_fatca_task >> archive_reports_task
route_to_irs_task >> archive_reports_task