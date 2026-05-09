from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator, BranchPythonOperator
from airflow.utils.trigger_rule import TriggerRule

# Default arguments as per pipeline description
default_args = {
    'owner': 'finance_engineering',
    'depends_on_past': False,
    'start_date': datetime(2024, 1, 1),
    'retries': 2,
    'retry_delay': timedelta(minutes=5),
}

def read_csv_func(**kwargs):
    """
    Simulates reading a financial transaction CSV file.
    In a real scenario, this would use pandas or csv module to read from a filesystem.
    """
    print("Reading financial transaction CSV file...")
    # Mocking processed data: a list of dicts representing transactions
    csv_data_processed = [
        {'id': 1, 'account_type': 'international'},
        {'id': 2, 'account_type': 'domestic'},
        {'id': 3, 'account_type': 'international'},
    ]
    kwargs['ti'].xcom_push(key='csv_data_processed', value=csv_data_processed)
    return "csv_data_processed"

def account_check_func(**kwargs):
    """
    Determines routing based on the transaction account type.
    Returns the task_id of the next step.
    """
    ti = kwargs['ti']
    data = ti.xcom_pull(key='csv_data_processed', task_ids='read_csv')
    
    if not data:
        raise ValueError("No data found to process.")

    # Logic: If any international accounts exist, we route to FATCA.
    # For the purpose of this branch, we check if the batch contains international accounts.
    has_international = any(row['account_type'] == 'international' for row in data)
    has_domestic = any(row['account_type'] == 'domestic' for row in data)

    # In a real branch, we might split the data, but here we follow the topology:
    # The branch decides which path the workflow takes.
    if has_international and has_domestic:
        # If both exist, in this specific topology, we simulate a split or a primary route.
        # To satisfy the branch_merge pattern where both can be reached, 
        # we return a decision. Since BranchPythonOperator returns ONE task_id,
        # a real implementation might use a different pattern, but we will follow 
        # the requirement to branch to FATCA or IRS.
        # For this implementation, we will route to FATCA if international exists.
        return 'route_to_fatca'
    elif has_international:
        return 'route_to_fatca'
    else:
        return 'route_to_irs'

def route_to_fatca_func(**kwargs):
    """Produces FATCA reports for international accounts."""
    print("Generating FATCA reports for international accounts...")
    return "fatca_report_generated"

def route_to_irs_func(**kwargs):
    """Produces IRS reports for domestic accounts."""
    print("Generating IRS reports for domestic accounts...")
    return "irs_report_generated"

def archive_reports_func(**kwargs):
    """Archives all generated regulatory reports to object storage."""
    print("Archiving all generated regulatory reports to secure object storage...")
    return "reports_archived"

with DAG(
    dag_id='synthetic-generator-v2__synthetic_branch_merge_03_regulatory_report_router',
    default_args=default_args,
    description='Read financial transaction CSV, route by account type, and archive reports',
    schedule_interval='@daily',
    catchup=False,
    tags=['finance', 'regulatory', 'batch'],
) as dag:

    read_csv = PythonOperator(
        task_id='read_csv',
        python_callable=read_csv_func,
    )

    account_check = BranchPythonOperator(
        task_id='account_check',
        python_callable=account_check_func,
    )

    route_to_fatca = PythonOperator(
        task_id='route_to_fatca',
        python_callable=route_to_fatca_func,
    )

    route_to_irs = PythonOperator(
        task_id='route_to_irs',
        python_callable=route_to_irs_func,
    )

    # archive_reports must run regardless of which branch was taken.
    # We use trigger_rule=TriggerRule.NONE_FAILED_MIN_ONE_SUCCESS to ensure 
    # it runs after the branch completes, even if one branch was skipped.
    archive_reports = PythonOperator(
        task_id='archive_reports',
        python_callable=archive_reports_func,
        trigger_rule=TriggerRule.NONE_FAILED_MIN_ONE_SUCCESS,
    )

    # Dependencies
    read_csv >> account_check
    account_check >> [route_to_fatca, route_to_irs]
    route_to_fatca >> archive_reports
    route_to_irs >> archive_reports