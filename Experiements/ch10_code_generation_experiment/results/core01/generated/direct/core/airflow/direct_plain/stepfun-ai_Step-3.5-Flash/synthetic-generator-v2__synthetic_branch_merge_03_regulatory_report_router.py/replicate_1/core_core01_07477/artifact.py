from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator, BranchPythonOperator
from airflow.utils.trigger_rule import TriggerRule

# Constants for file paths - these should be configured via Airflow Variables/Connections in production
INPUT_FILE_PATH = "/opt/airflow/data/financial_transactions.csv"
ARCHIVE_DIR = "/opt/airflow/archive/"

default_args = {
    "owner": "airflow",
    "depends_on_past": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
    "email_on_failure": False,
    "email_on_retry": False,
}

def read_csv_func(**context):
    """Read financial transaction CSV file and push processed data to XCom."""
    import csv
    from io import StringIO
    
    with open(INPUT_FILE_PATH, 'r') as f:
        csv_content = f.read()
    
    # Parse CSV to validate structure
    f = StringIO(csv_content)
    reader = csv.DictReader(f)
    rows = list(reader)
    
    # Push processed CSV data to XCom
    context['ti'].xcom_push(key='csv_data_processed', value=csv_content)
    context['ti'].xcom_push(key='row_count', value=len(rows))
    return f"Read {len(rows)} transactions from {INPUT_FILE_PATH}"

def account_check_func(**context):
    """Determine routing based on account type and return branch task IDs."""
    ti = context['ti']
    csv_data = ti.xcom_pull(task_ids='read_csv', key='csv_data_processed')
    
    import csv
    from io import StringIO
    
    f = StringIO(csv_data)
    reader = csv.DictReader(f)
    
    # Check if we have both account types in the batch
    has_international = False
    has_domestic = False
    
    for row in reader:
        account_type = row.get('account_type', '').lower()
        if account_type == 'international':
            has_international = True
        elif account_type == 'domestic':
            has_domestic = True
    
    # Build routing decision
    routing_decision = {
        'has_international': has_international,
        'has_domestic': has_domestic,
        'branch_to_fatca': has_international,
        'branch_to_irs': has_domestic
    }
    
    ti.xcom_push(key='routing_decision', value=routing_decision)
    
    # Return list of task IDs to execute based on account types present
    branch_tasks = []
    if has_international:
        branch_tasks.append('route_to_fatca')
    if has_domestic:
        branch_tasks.append('route_to_irs')
    
    # If no valid account types found, still proceed to archive (empty reports)
    if not branch_tasks:
        branch_tasks.append('route_to_fatca')  # Will generate empty report
        branch_tasks.append('route_to_irs')
    
    return branch_tasks

def route_to_fatca_func(**context):
    """Generate FATCA report for international accounts."""
    ti = context['ti']
    csv_data = ti.xcom_pull(task_ids='read_csv', key='csv_data_processed')
    routing_decision = ti.xcom_pull(task_ids='account_check', key='routing_decision')
    
    import csv
    from io import StringIO
    
    f = StringIO(csv_data)
    reader = csv.DictReader(f)
    
    # Filter international accounts
    international_rows = []
    for row in reader:
        if row.get('account_type', '').lower() == 'international':
            international_rows.append(row)
    
    # Generate FATCA report (CSV format)
    if international_rows:
        output = StringIO()
        writer = csv.DictWriter(output, fieldnames=reader.fieldnames)
        writer.writeheader()
        writer.writerows(international_rows)
        report_content = output.getvalue()
    else:
        report_content = "No international accounts found for FATCA reporting\n"
    
    ti.xcom_push(key='fatca_report_generated', value=report_content)
    return f"Generated FATCA report with {len(international_rows)} transactions"

def route_to_irs_func(**context):
    """Generate IRS report for domestic accounts."""
    ti = context['ti']
    csv_data = ti.xcom_pull(task_ids='read_csv', key='csv_data_processed')
    
    import csv
    from io import StringIO
    
    f = StringIO(csv_data)
    reader = csv.DictReader(f)
    
    # Filter domestic accounts
    domestic_rows = []
    for row in reader:
        if row.get('account_type', '').lower() == 'domestic':
            domestic_rows.append(row)
    
    # Generate IRS report (CSV format)
    if domestic_rows:
        output = StringIO()
        writer = csv.DictWriter(output, fieldnames=reader.fieldnames)
        writer.writeheader()
        writer.writerows(domestic_rows)
        report_content = output.getvalue()
    else:
        report_content = "No domestic accounts found for IRS reporting\n"
    
    ti.xcom_push(key='irs_report_generated', value=report_content)
    return f"Generated IRS report with {len(domestic_rows)} transactions"

def archive_reports_func(**context):
    """Archive all generated regulatory reports to secure storage."""
    ti = context['ti']
    
    # Pull reports from XCom (handle cases where one branch didn't run)
    try:
        fatca_report = ti.xcom_pull(task_ids='route_to_fatca', key='fatca_report_generated')
    except:
        fatca_report = "FATCA report not generated\n"
    
    try:
        irs_report = ti.xcom_pull(task_ids='route_to_irs', key='irs_report_generated')
    except:
        irs_report = "IRS report not generated\n"
    
    import os
    from datetime import datetime
    
    # Create archive directory if it doesn't exist
    os.makedirs(ARCHIVE_DIR, exist_ok=True)
    
    # Generate timestamped filenames
    timestamp = datetime.now().strftime('%Y%m%d_%H%M%S')
    fatca_filename = f"fatca_report_{timestamp}.csv"
    irs_filename = f"irs_report_{timestamp}.csv"
    
    # Write reports to archive
    fatca_path = os.path.join(ARCHIVE_DIR, fatca_filename)
    irs_path = os.path.join(ARCHIVE_DIR, irs_filename)
    
    with open(fatca_path, 'w') as f:
        f.write(fatca_report)
    
    with open(irs_path, 'w') as f:
        f.write(irs_report)
    
    archive_result = {
        'fatca_archived': fatca_path,
        'irs_archived': irs_path,
        'timestamp': timestamp
    }
    
    ti.xcom_push(key='reports_archived', value=archive_result)
    return f"Archived reports to {ARCHIVE_DIR}"

with DAG(
    "regulatory_report_router",
    default_args=default_args,
    description="Read financial transactions, route by account type to FATCA/IRS reporting, and archive results",
    schedule_interval="@daily",
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=["finance", "regulatory", "branch_merge"],
) as dag:

    read_csv = PythonOperator(
        task_id="read_csv",
        python_callable=read_csv_func,
        provide_context=True,
    )

    account_check = BranchPythonOperator(
        task_id="account_check",
        python_callable=account_check_func,
        provide_context=True,
    )

    route_to_fatca = PythonOperator(
        task_id="route_to_fatca",
        python_callable=route_to_fatca_func,
        provide_context=True,
    )

    route_to_irs = PythonOperator(
        task_id="route_to_irs",
        python_callable=route_to_irs_func,
        provide_context=True,
    )

    archive_reports = PythonOperator(
        task_id="archive_reports",
        python_callable=archive_reports_func,
        provide_context=True,
        trigger_rule=TriggerRule.ALL_DONE,  # Run even if one branch was skipped
    )

    # Define dependencies
    read_csv >> account_check
    account_check >> [route_to_fatca, route_to_irs]
    [route_to_fatca, route_to_irs] >> archive_reports