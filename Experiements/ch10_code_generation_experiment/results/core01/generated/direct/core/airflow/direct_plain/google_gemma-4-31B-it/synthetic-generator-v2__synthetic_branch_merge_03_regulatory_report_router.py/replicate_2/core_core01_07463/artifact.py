import logging
from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator, BranchPythonOperator
from airflow.utils.trigger_rule import TriggerRule

# Default arguments for the DAG
default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'start_date': datetime(2024, 1, 1),
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 2,
    'retry_delay': timedelta(minutes=5),
}

def read_csv_func(**kwargs):
    """
    Objective: Read the financial transaction CSV file.
    Integration: filesystem
    """
    logging.info("Reading financial transaction CSV file from filesystem...")
    # Mocking the reading of a CSV file
    csv_data = [{"id": 1, "type": "international", "amount": 1000}, 
                {"id": 2, "type": "domestic", "amount": 500}]
    kwargs['ti'].xcom_push(key='csv_data_processed', value=csv_data)
    logging.info("CSV data processed and pushed to XCom.")

def account_check_func(**kwargs):
    """
    Objective: Determine routing based on the transaction account type.
    Returns the task_id of the next task to execute.
    """
    ti = kwargs['ti']
    data = ti.xcom_pull(task_ids='read_csv', key='csv_data_processed')
    
    if not data:
        raise ValueError("No CSV data found in XCom")

    # Logic: If any international accounts exist, route to FATCA, else IRS.
    # In a real scenario, this might split the data or route based on a specific flag.
    has_international = any(row['type'] == 'international' for row in data)
    
    if has_international:
        logging.info("Routing decision: FATCA (International accounts detected)")
        return 'route_to_fatca'
    else:
        logging.info("Routing decision: IRS (Only domestic accounts detected)")
        return 'route_to_irs'

def route_to_fatca_func(**kwargs):
    """
    Objective: Produce FATCA reports for international accounts.
    Integration: FATCA regulatory system
    """
    ti = kwargs['ti']
    data = ti.xcom_pull(task_ids='read_csv', key='csv_data_processed')
    logging.info(f"Generating FATCA reports for data: {data}")
    # Mock report generation
    report_id = "FATCA_REPORT_2024_001"
    ti.xcom_push(key='fatca_report_generated', value=report_id)
    logging.info(f"FATCA report {report_id} generated.")

def route_to_irs_func(**kwargs):
    """
    Objective: Produce IRS reports for domestic accounts.
    Integration: IRS regulatory system
    """
    ti = kwargs['ti']
    data = ti.xcom_pull(task_ids='read_csv', key='csv_data_processed')
    logging.info(f"Generating IRS reports for data: {data}")
    # Mock report generation
    report_id = "IRS_REPORT_2024_001"
    ti.xcom_push(key='irs_report_generated', value=report_id)
    logging.info(f"IRS report {report_id} generated.")

def archive_reports_func(**kwargs):
    """
    Objective: Archive all generated regulatory reports.
    Integration: object storage
    """
    ti = kwargs['ti']
    fatca_rep = ti.xcom_pull(task_ids='route_to_fatca', key='fatca_report_generated')
    irs_rep = ti.xcom_pull(task_ids='route_to_irs', key='irs_report_generated')
    
    reports = [r for r in [fatca_rep, irs_rep] if r]
    logging.info(f"Archiving reports to object storage: {reports}")
    logging.info("Reports successfully archived.")
    return "reports_archived"

with DAG(
    dag_id='synthetic-generator-v2__synthetic_branch_merge_03_regulatory_report_router',
    default_args=default_args,
    description='Read financial transaction CSV, route by account type, and archive reports',
    schedule_interval='@daily',
    catchup=False,
    tags=['finance', 'regulatory'],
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

    archive_reports = PythonOperator(
        task_id='archive_reports',
        python_callable=archive_reports_func,
        # TriggerRule.NONE_FAILED_MIN_ONE_SUCCESS ensures that if one branch is skipped, 
        # the archive step still runs as long as the active branch succeeded.
        trigger_rule=TriggerRule.NONE_FAILED_MIN_ONE_SUCCESS,
    )

    # Topology: read_csv -> account_check -> (route_to_fatca OR route_to_irs) -> archive_reports
    read_csv >> account_check
    account_check >> [route_to_fatca, route_to_irs]
    route_to_fatca >> archive_reports
    route_to_irs >> archive_reports