import json
import os
from datetime import datetime, timedelta
from typing import Any, Dict, List

from airflow import DAG
from airflow.decorators import task
from airflow.exceptions import AirflowSkipException
from airflow.models.baseoperator import chain
from airflow.operators.python import BranchPythonOperator, PythonOperator
from airflow.utils.trigger_rule import TriggerRule

# Default arguments for the DAG
default_args = {
    "owner": "airflow",
    "depends_on_past": False,
    "start_date": datetime(2024, 1, 1),
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
    "email_on_failure": False,
    "email_on_retry": False,
}

# Define the DAG
with DAG(
    dag_id="synthetic-generator-v2__synthetic_branch_merge_03_regulatory_report_router",
    description="Read a financial transaction CSV batch, route transactions by account type to FATCA or IRS reporting, and archive the resulting reports.",
    schedule_interval="@daily",
    catchup=False,
    default_args=default_args,
    tags=["finance", "regulatory", "branch_merge"],
) as dag:

    @task(retries=2, retry_delay=timedelta(minutes=5))
    def read_csv() -> List[Dict[str, Any]]:
        """
        Step 1: Read the financial transaction CSV file.
        Inputs: financial transaction CSV file (assumed to be at a predefined path)
        Outputs: csv_data_processed (list of dictionaries representing rows)
        """
        # In a real scenario, you would read from a specific path.
        # For demonstration, we simulate reading a CSV.
        import csv

        csv_file_path = "/path/to/financial_transactions.csv"
        # Simulated reading - replace with actual CSV reading logic.
        # Example: with open(csv_file_path, 'r') as f:
        #             reader = csv.DictReader(f)
        #             data = [row for row in reader]
        data = [
            {"transaction_id": "T001", "account_type": "international", "amount": 1000},
            {"transaction_id": "T002", "account_type": "domestic", "amount": 500},
            {"transaction_id": "T003", "account_type": "international", "amount": 750},
        ]
        print(f"Read {len(data)} transactions from CSV.")
        return data

    @task(retries=2, retry_delay=timedelta(minutes=5))
    def account_check(csv_data: List[Dict[str, Any]]) -> str:
        """
        Step 2: Determine routing based on the transaction account type.
        Inputs: csv_data_processed
        Outputs: routing_decision (branch choice)
        Logic: If any transaction is international, route to FATCA; otherwise, route to IRS.
        """
        # Simple logic: if any transaction is international, go to FATCA, else IRS.
        has_international = any(
            row.get("account_type") == "international" for row in csv_data
        )
        if has_international:
            decision = "route_to_fatca"
        else:
            decision = "route_to_irs"
        print(f"Routing decision: {decision}")
        return decision

    @task(retries=2, retry_delay=timedelta(minutes=5))
    def route_to_fatca(csv_data: List[Dict[str, Any]]) -> str:
        """
        Step 3: Produce FATCA reports for international accounts.
        Inputs: csv_data_processed
        Outputs: fatca_report_generated (report identifier)
        """
        # Filter international transactions
        international_txns = [
            row for row in csv_data if row.get("account_type") == "international"
        ]
        # Simulate report generation
        report_id = f"FATCA_REPORT_{datetime.now().strftime('%Y%m%d_%H%M%S')}"
        print(
            f"Generated FATCA report {report_id} with {len(international_txns)} international transactions."
        )
        # In reality, you would call an external FATCA system here.
        return report_id

    @task(retries=2, retry_delay=timedelta(minutes=5))
    def route_to_irs(csv_data: List[Dict[str, Any]]) -> str:
        """
        Step 4: Produce IRS reports for domestic accounts.
        Inputs: csv_data_processed
        Outputs: irs_report_generated (report identifier)
        """
        # Filter domestic transactions
        domestic_txns = [
            row for row in csv_data if row.get("account_type") == "domestic"
        ]
        # Simulate report generation
        report_id = f"IRS_REPORT_{datetime.now().strftime('%Y%m%d_%H%M%S')}"
        print(
            f"Generated IRS report {report_id} with {len(domestic_txns)} domestic transactions."
        )
        # In reality, you would call an external IRS system here.
        return report_id

    @task(
        retries=2,
        retry_delay=timedelta(minutes=5),
        trigger_rule=TriggerRule.NONE_FAILED_MIN_ONE_SUCCESS,
    )
    def archive_reports(fatca_report: str = None, irs_report: str = None) -> str:
        """
        Step 5: Archive all generated regulatory reports.
        Inputs: fatca_report_generated, irs_report_generated
        Outputs: reports_archived (archive confirmation)
        """
        reports_to_archive = []
        if fatca_report:
            reports_to_archive.append(fatca_report)
        if irs_report:
            reports_to_archive.append(irs_report)

        if not reports_to_archive:
            raise ValueError("No reports to archive.")

        # Simulate archiving to object storage
        archive_id = f"ARCHIVE_{datetime.now().strftime('%Y%m%d_%H%M%S')}"
        print(f"Archived reports {reports_to_archive} with ID {archive_id}")
        # In reality, you would upload to S3, GCS, etc.
        return archive_id

    # Define task dependencies
    csv_data = read_csv()
    decision = account_check(csv_data)

    # Branching logic
    branch_task = BranchPythonOperator(
        task_id="branch_on_account_check",
        python_callable=lambda decision_id: decision_id,
        op_args=[decision],
    )

    fatca_report = route_to_fatca(csv_data)
    irs_report = route_to_irs(csv_data)

    # Set up branching: the branch task decides which reporting path to take.
    # We need to ensure only one reporting path runs based on the decision.
    # However, the DAG description suggests both routes might be needed if data contains both types.
    # We'll implement a more flexible branching: run both if needed, but skip if no data.
    # Instead of a strict branch, we'll use conditional execution inside tasks.
    # But the description says "branch decision with two regulatory-reporting destinations".
    # Let's implement a true branch: only one of route_to_fatca or route_to_irs runs.

    # Redefine route_to_fatca and route_to_irs as regular PythonOperators to allow skipping.
    def route_to_fatca_func(**kwargs):
        ti = kwargs["ti"]
        csv_data = ti.xcom_pull(task_ids="read_csv")
        decision = ti.xcom_pull(task_ids="account_check")
        if decision != "route_to_fatca":
            raise AirflowSkipException("Skipping FATCA route as decision is IRS.")
        return route_to_fatca(csv_data)

    def route_to_irs_func(**kwargs):
        ti = kwargs["ti"]
        csv_data = ti.xcom_pull(task_ids="read_csv")
        decision = ti.xcom_pull(task_ids="account_check")
        if decision != "route_to_irs":
            raise AirflowSkipException("Skipping IRS route as decision is FATCA.")
        return route_to_irs(csv_data)

    fatca_task = PythonOperator(
        task_id="route_to_fatca",
        python_callable=route_to_fatca_func,
        retries=2,
        retry_delay=timedelta(minutes=5),
    )

    irs_task = PythonOperator(
        task_id="route_to_irs",
        python_callable=route_to_irs_func,
        retries=2,
        retry_delay=timedelta(minutes=5),
    )

    archive_task = archive_reports()

    # Set dependencies
    csv_data >> decision >> branch_task
    branch_task >> [fatca_task, irs_task]
    [fatca_task, irs_task] >> archive_task