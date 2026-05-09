from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator, BranchPythonOperator
from airflow.operators.empty import EmptyOperator

# Default arguments as per pipeline description
default_args = {
    'owner': 'finance_data_eng',
    'depends_on_past': False,
    'retries': 2,
    'retry_delay': timedelta(minutes=5),
}

def read_csv_func(**kwargs):
    """
    Objective: Read the financial transaction CSV file.
    Mechanism: python_callable
    """
    # In a real scenario, this would use pandas or csv module to read from filesystem
    print("Reading financial transaction CSV file...")
    # Simulating output: csv_data_processed
    return {"status": "success", "data_path": "/tmp/transactions.csv", "accounts": ["international", "domestic"]}

def account_check_func(**kwargs):
    """
    Objective: Determine routing based on the transaction account type.
    Mechanism: python_callable (Branching logic)
    """
    # Pulling data from previous task via XCom
    ti = kwargs['ti']
    csv_data = ti.xcom_pull(task_ids='read_csv')
    
    # Logic to decide branch
    # For demonstration, we check if 'international' exists in the simulated data
    accounts = csv_data.get("accounts", [])
    
    if "international" in accounts:
        print("Routing decision: FATCA")
        return "route_to_fatca"
    else:
        print("Routing decision: IRS")
        return "route_to_irs"

def route_to_fatca_func(**kwargs):
    """
    Objective: Produce FATCA reports for international accounts.
    Mechanism: python_callable
    """
    print("Generating FATCA reports for international accounts...")
    return "fatca_report_generated"

def route_to_irs_func(**kwargs):
    """
    Objective: Produce IRS reports for domestic accounts.
    Mechanism: python_callable
    """
    print("Generating IRS reports for domestic accounts...")
    return "irs_report_generated"

def archive_reports_func(**kwargs):
    """
    Objective: Archive all generated regulatory reports.
    Mechanism: python_callable
    """
    ti = kwargs['ti']
    # Pulling results from branches
    fatca_status = ti.xcom_pull(task_ids='route_to_fatca')
    irs_status = ti.xcom_pull(task_ids='route_to_irs')
    
    print(f"Archiving reports. FATCA status: {fatca_status}, IRS status: {irs_status}")
    print("Reports successfully moved to secure object storage.")
    return "reports_archived"

with DAG(
    dag_id='synthetic-generator-v2__synthetic_branch_merge_03_regulatory_report_router',
    default_args=default_args,
    description='Read a financial transaction CSV batch, route transactions by account type to FATCA or IRS reporting, and archive the resulting reports.',
    schedule_interval='@daily',
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=['finance', 'regulatory', 'batch'],
) as dag:

    # 1. Read CSV
    read_csv = PythonOperator(
        task_id='read_csv',
        python_callable=read_csv_func,
    )

    # 2. Account Check (Branching)
    account_check = BranchPythonOperator(
        task_id='account_check',
        python_callable=account_check_func,
    )

    # 3. FATCA Route
    route_to_fatca = PythonOperator(
        task_id='route_to_fatca',
        python_callable=route_to_fatca_func,
    )

    # 4. IRS Route
    route_to_irs = PythonOperator(
        task_id='route_to_irs',
        python_callable=route_to_irs_func,
    )

    # 5. Archive (Merge point)
    # Note: trigger_rule='none_failed_min_one_success' is used because in a branch, 
    # one of the upstream tasks will be skipped.
    archive_reports = PythonOperator(
        task_id='archive_reports',
        python_callable=archive_reports_func,
        trigger_rule='none_failed_min_one_success'
    )

    # Define Dependencies
    read_csv >> account_check
    account_check >> [route_to_fatca, route_to_irs]
    route_to_fatca >> archive_reports
    route_to_irs >> archive_reports