"""
Regulatory Report Router DAG

Reads a financial transaction CSV batch, routes transactions by account type
to FATCA or IRS reporting, and archives the resulting reports.

Topology: Branch-Merge pattern
- Entry: read_csv
- Branch: account_check (routes to FATCA or IRS)
- Merge: archive_reports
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


with DAG(
    dag_id="regulatory_report_router",
    schedule_interval="@daily",
    start_date=datetime(2024, 1, 1),
    catchup=False,
    default_args=default_args,
    description="Route financial transactions to FATCA or IRS reporting",
    tags=["finance", "regulatory", "branch_merge"],
) as dag:

    def read_csv(**context):
        """Read the financial transaction CSV file from filesystem."""
        # Simulate reading CSV file from filesystem
        # In production, read from actual file path on filesystem
        csv_data = {
            "transactions": [
                {"id": 1, "account_type": "domestic", "amount": 1000},
                {"id": 2, "account_type": "international", "amount": 5000},
            ],
            "file_processed": "financial_transactions.csv",
        }
        context["ti"].xcom_push(key="csv_data_processed", value=csv_data)
        return csv_data

    def account_check(**context):
        """Determine routing based on the transaction account type."""
        csv_data = context["ti"].xcom_pull(
            task_ids="read_csv", key="csv_data_processed"
        )

        # Determine routing: international accounts -> FATCA, domestic -> IRS
        transactions = csv_data.get("transactions", [])
        has_international = any(
            t.get("account_type") == "international" for t in transactions
        )

        routing_decision = "fatca" if has_international else "irs"
        context["ti"].xcom_push(key="routing_decision", value=routing_decision)

        # Return task_id for BranchPythonOperator
        return "route_to_fatca" if has_international else "route_to_irs"

    def route_to_fatca(**context):
        """Produce FATCA reports for international accounts."""
        csv_data = context["ti"].xcom_pull(
            task_ids="read_csv", key="csv_data_processed"
        )

        # Generate FATCA report for international transactions
        transactions = csv_data.get("transactions", [])
        fatca_report = {
            "report_type": "FATCA",
            "transactions": [
                t for t in transactions if t.get("account_type") == "international"
            ],
            "generated_at": datetime.utcnow().isoformat(),
            "destination": "FATCA regulatory system",
        }

        context["ti"].xcom_push(key="fatca_report_generated", value=fatca_report)
        return fatca_report

    def route_to_irs(**context):
        """Produce IRS reports for domestic accounts."""
        csv_data = context["ti"].xcom_pull(
            task_ids="read_csv", key="csv_data_processed"
        )

        # Generate IRS report for domestic transactions
        transactions = csv_data.get("transactions", [])
        irs_report = {
            "report_type": "IRS",
            "transactions": [
                t for t in transactions if t.get("account_type") == "domestic"
            ],
            "generated_at": datetime.utcnow().isoformat(),
            "destination": "IRS regulatory system",
        }

        context["ti"].xcom_push(key="irs_report_generated", value=irs_report)
        return irs_report

    def archive_reports(**context):
        """Archive all generated regulatory reports to object storage."""
        # Pull reports from XCom (one may be None if branch was skipped)
        fatca_report = context["ti"].xcom_pull(
            task_ids="route_to_fatca", key="fatca_report_generated"
        )
        irs_report = context["ti"].xcom_pull(
            task_ids="route_to_irs", key="irs_report_generated"
        )

        # Archive the generated report(s) to secure object storage
        archived_reports = {
            "fatca_archived": fatca_report is not None,
            "irs_archived": irs_report is not None,
            "report_archived": fatca_report if fatca_report else irs_report,
            "archived_at": datetime.utcnow().isoformat(),
            "archive_location": "secure_archive/reports/",
        }

        context["ti"].xcom_push(key="reports_archived", value=archived_reports)
        return archived_reports

    # Task definitions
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
        trigger_rule=TriggerRule.ONE_SUCCESS,
    )

    # Task dependencies: branch-merge pattern
    # read_csv -> account_check -> [route_to_fatca | route_to_irs] -> archive_reports
    read_csv_task >> account_check_task >> [route_to_fatca_task, route_to_irs_task] >> archive_reports_task