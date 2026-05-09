from __future__ import annotations

import pendulum
from airflow.models.dag import DAG
from airflow.operators.python import PythonOperator, BranchPythonOperator
from airflow.utils.trigger_rule import TriggerRule

# Default arguments for the DAG
default_args = {
    "owner": "airflow",
    "retries": 2,
    "retry_delay": pendulum.duration(minutes=5),
}

# Mock functions for the pipeline steps
def read_csv_function(**context):
    """Read the financial transaction CSV file."""
    # Simulate reading CSV file
    csv_data = {
        "transactions": [
            {"account_id": "ACC001", "account_type": "domestic", "amount": 1000},
            {"account_id": "ACC002", "account_type": "international", "amount": 2000},
            {"account_id": "ACC003", "account_type": "domestic", "amount": 1500},
        ]
    }
    # Push processed data to XCom
    context["task_instance"].xcom_push(key="csv_data_processed", value=csv_data)
    print("CSV file read and processed successfully")
    return csv_data


def account_check_function(**context):
    """Determine routing based on the transaction account type."""
    # Get CSV data from XCom
    csv_data = context["task_instance"].xcom_pull(
        task_ids="read_csv", key="csv_data_processed"
    )
    
    # Check if we have both domestic and international accounts
    account_types = set(
        transaction["account_type"] for transaction in csv_data["transactions"]
    )
    
    # Determine which routes to take
    routes = []
    if "domestic" in account_types:
        routes.append("route_to_irs")
    if "international" in account_types:
        routes.append("route_to_fatca")
    
    # Return the list of tasks to execute
    return routes


def route_to_fatca_function(**context):
    """Produce FATCA reports for international accounts."""
    # Get CSV data from XCom
    csv_data = context["task_instance"].xcom_pull(
        task_ids="read_csv", key="csv_data_processed"
    )
    
    # Filter international accounts
    international_accounts = [
        tx for tx in csv_data["transactions"] if tx["account_type"] == "international"
    ]
    
    # Generate FATCA report
    fatca_report = {
        "report_type": "FATCA",
        "accounts": international_accounts,
        "generated_at": pendulum.now().isoformat(),
    }
    
    # Push report to XCom
    context["task_instance"].xcom_push(key="fatca_report_generated", value=fatca_report)
    print(f"FATCA report generated for {len(international_accounts)} international accounts")
    return fatca_report


def route_to_irs_function(**context):
    """Produce IRS reports for domestic accounts."""
    # Get CSV data from XCom
    csv_data = context["task_instance"].xcom_pull(
        task_ids="read_csv", key="csv_data_processed"
    )
    
    # Filter domestic accounts
    domestic_accounts = [
        tx for tx in csv_data["transactions"] if tx["account_type"] == "domestic"
    ]
    
    # Generate IRS report
    irs_report = {
        "report_type": "IRS",
        "accounts": domestic_accounts,
        "generated_at": pendulum.now().isoformat(),
    }
    
    # Push report to XCom
    context["task_instance"].xcom_push(key="irs_report_generated", value=irs_report)
    print(f"IRS report generated for {len(domestic_accounts)} domestic accounts")
    return irs_report


def archive_reports_function(**context):
    """Archive all generated regulatory reports."""
    # Pull reports from XCom
    fatca_report = context["task_instance"].xcom_pull(
        task_ids="route_to_fatca", key="fatca_report_generated"
    )
    irs_report = context["task_instance"].xcom_pull(
        task_ids="route_to_irs", key="irs_report_generated"
    )
    
    # Archive reports
    archived_reports = []
    archive_timestamp = pendulum.now().isoformat()
    
    if fatca_report:
        archived_reports.append(
            {
                "report": fatca_report,
                "archive_location": f"secure_archive/fatca_report_{archive_timestamp}.json",
            }
        )
        print(f"Archived FATCA report to secure_archive/fatca_report_{archive_timestamp}.json")
    
    if irs_report:
        archived_reports.append(
            {
                "report": irs_report,
                "archive_location": f"secure_archive/irs_report_{archive_timestamp}.json",
            }
        )
        print(f"Archived IRS report to secure_archive/irs_report_{archive_timestamp}.json")
    
    # Push archive confirmation to XCom
    context["task_instance"].xcom_push(
        key="reports_archived", value={"archived_count": len(archived_reports)}
    )
    
    print(f"Successfully archived {len(archived_reports)} reports")
    return archived_reports


with DAG(
    dag_id="regulatory_report_router",
    default_args=default_args,
    schedule_interval="@daily",
    start_date=pendulum.datetime(2024, 1, 1, tz="UTC"),
    catchup=False,
    tags=["finance", "regulatory", "batch"],
    doc_md="""
    ### Regulatory Report Router
    
    This pipeline reads financial transaction CSV files, routes transactions by account type 
    to FATCA or IRS reporting systems, and archives the resulting reports.
    
    **Flow:**
    1. Read CSV file with transaction data
    2. Check account types and route accordingly
    3. Generate FATCA reports for international accounts
    4. Generate IRS reports for domestic accounts
    5. Archive all generated reports
    """,
) as dag:
    
    # Task 1: Read CSV file
    read_csv = PythonOperator(
        task_id="read_csv",
        python_callable=read_csv_function,
    )
    
    # Task 2: Check account types and determine routing (branching point)
    account_check = BranchPythonOperator(
        task_id="account_check",
        python_callable=account_check_function,
    )
    
    # Task 3: Route to FATCA for international accounts
    route_to_fatca = PythonOperator(
        task_id="route_to_fatca",
        python_callable=route_to_fatca_function,
    )
    
    # Task 4: Route to IRS for domestic accounts
    route_to_irs = PythonOperator(
        task_id="route_to_irs",
        python_callable=route_to_irs_function,
    )
    
    # Task 5: Archive all reports
    archive_reports = PythonOperator(
        task_id="archive_reports",
        python_callable=archive_reports_function,
        trigger_rule=TriggerRule.NONE_FAILED_MIN_ONE_SUCCESS,
    )
    
    # Define dependencies
    read_csv >> account_check
    account_check >> [route_to_fatca, route_to_irs]
    route_to_fatca >> archive_reports
    route_to_irs >> archive_reports