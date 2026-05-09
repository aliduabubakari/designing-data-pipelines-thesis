"""
Regulatory Report Router DAG

Reads a financial transaction CSV batch, routes transactions by account type
to FATCA or IRS reporting, and archives the resulting reports.
"""

from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.python import BranchPythonOperator, PythonOperator
from airflow.utils.trigger_rule import TriggerRule


default_args = {
    "owner": "airflow",
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
}


def read_csv(**context):
    """Read the financial transaction CSV file from filesystem."""
    print("Reading financial transaction CSV file...")
    # In production, read from actual filesystem path
    # Returns processed CSV content with transaction and account-type fields
    csv_data = {
        "transactions": [
            {"id": "TXN001", "amount": 10000.00, "account_type": "international", "account_id": "ACC_INT_001"},
            {"id": "TXN002", "amount": 5000.00, "account_type": "domestic", "account_id": "ACC_DOM_001"},
        ],
        "status": "processed",
        "record_count": 2,
        "source_file": "transactions_batch.csv",
    }
    context["ti"].xcom_push(key="csv_data_processed", value=csv_data)
    return csv_data


def account_check(**context):
    """Determine routing based on the transaction account type."""
    ti = context["ti"]
    csv_data = ti.xcom_pull(key="csv_data_processed", task_ids="read_csv")

    if csv_data is None:
        csv_data = {"transactions": []}

    # Analyze account types in transaction data to determine routing
    # Route to FATCA for international accounts, IRS for domestic accounts
    transactions = csv_data.get("transactions", [])
    has_international = any(
        txn.get("account_type") == "international" for txn in transactions
    )

    # Branch decision: FATCA for international, IRS for domestic
    routing_decision = "route_to_fatca" if has_international else "route_to_irs"
    ti.xcom_push(key="routing_decision", value=routing_decision)

    print(f"Routing decision: {routing_decision}")
    return routing_decision


def route_to_fatca(**context):
    """Produce FATCA reports for international accounts."""
    ti = context["ti"]
    csv_data = ti.xcom_pull(key="csv_data_processed", task_ids="read_csv")

    print("Generating FATCA report for international accounts...")
    # Integration with FATCA regulatory reporting system
    # Filter and process international account transactions
    fatca_report = {
        "report_type": "FATCA",
        "status": "generated",
        "data": csv_data,
        "destination": "FATCA_regulatory_system",
        "generated_at": datetime.utcnow().isoformat(),
    }
    ti.xcom_push(key="fatca_report_generated", value=fatca_report)
    return fatca_report


def route_to_irs(**context):
    """Produce IRS reports for domestic accounts."""
    ti = context["ti"]
    csv_data = ti.xcom_pull(key="csv_data_processed", task_ids="read_csv")

    print("Generating IRS report for domestic accounts...")
    # Integration with IRS regulatory reporting system
    # Filter and process domestic account transactions
    irs_report = {
        "report_type": "IRS",
        "status": "generated",
        "data": csv_data,
        "destination": "IRS_regulatory_system",
        "generated_at": datetime.utcnow().isoformat(),
    }
    ti.xcom_push(key="irs_report_generated", value=irs_report)
    return irs_report


def archive_reports(**context):
    """Archive all generated regulatory reports to object storage."""
    ti = context["ti"]

    # Pull reports from whichever branch was executed
    fatca_report = ti.xcom_pull(key="fatca_report_generated", task_ids="route_to_fatca")
    irs_report = ti.xcom_pull(key="irs_report_generated", task_ids="route_to_irs")

    print("Archiving regulatory reports to secure archive location...")
    # Archive to object storage (e.g., S3, GCS, Azure Blob)
    archived = {
        "status": "archived",
        "fatca_report": fatca_report,
        "irs_report": irs_report,
        "archive_location": "secure_archive_bucket/regulatory_reports/",
        "archived_at": datetime.utcnow().isoformat(),
    }
    ti.xcom_push(key="reports_archived", value=archived)
    return archived


with DAG(
    dag_id="regulatory_report_router",
    default_args=default_args,
    description="Read a financial transaction CSV batch, route transactions by account type to FATCA or IRS reporting, and archive the resulting reports.",
    schedule_interval="@daily",
    start_date=datetime(2024, 1, 1),
    catchup=False,
) as dag:

    read_csv_task = PythonOperator(
        task_id="read_csv",
        python_callable=read_csv,
    )

    account_check_task = BranchPythonOperator(
        task_id="account_check",
        python_callable=account_check,
    )

    route_to_fatca_task = PythonOperator(
        task_id="route_to_fatca",
        python_callable=route_to_fatca,
    )

    route_to_irs_task = PythonOperator(
        task_id="route_to_irs",
        python_callable=route_to_irs,
    )

    archive_reports_task = PythonOperator(
        task_id="archive_reports",
        python_callable=archive_reports,
        trigger_rule=TriggerRule.NONE_FAILED_MIN_ONE_SUCCESS,
    )

    # Define explicit dependencies: branch-merge pattern
    # read_csv -> account_check -> [route_to_fatca | route_to_irs] -> archive_reports
    read_csv_task >> account_check_task >> [route_to_fatca_task, route_to_irs_task] >> archive_reports_task