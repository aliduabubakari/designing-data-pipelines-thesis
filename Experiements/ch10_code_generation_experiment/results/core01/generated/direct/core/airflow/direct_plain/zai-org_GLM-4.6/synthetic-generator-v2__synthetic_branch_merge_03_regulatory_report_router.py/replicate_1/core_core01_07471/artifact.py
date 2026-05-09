from __future__ import annotations

import datetime
import logging
from typing import Any

from airflow.models.dag import DAG
from airflow.operators.python import BranchPythonOperator, PythonOperator
from airflow.utils.trigger_rule import TriggerRule

default_args = {
    "owner": "airflow",
    "depends_on_past": False,
    "retries": 2,
    "retry_delay": datetime.timedelta(minutes=5),
    "start_date": datetime.datetime(2024, 1, 1),
}

with DAG(
    dag_id="regulatory_report_router",
    default_args=default_args,
    schedule_interval="@daily",
    catchup=False,
    tags=["finance", "regulatory", "batch"],
    description="Read financial transaction CSV, route by account type to FATCA/IRS, and archive reports",
) as dag:
    
    def read_csv_function(**context: Any) -> dict[str, Any]:
        """Read the financial transaction CSV file."""
        logging.info("Reading financial transaction CSV file")
        # Mock CSV data processing
        csv_data = {
            "transactions": [
                {"account_id": "ACC001", "account_type": "domestic", "amount": 1000},
                {"account_id": "ACC002", "account_type": "international", "amount": 2000},
                {"account_id": "ACC003", "account_type": "domestic", "amount": 1500},
            ],
            "total_records": 3,
        }
        logging.info(f"Processed {csv_data['total_records']} transactions")
        return csv_data
    
    def account_check_function(**context: Any) -> str:
        """Determine routing based on the transaction account type."""
        csv_data = context["task_instance"].xcom_pull(task_ids="read_csv")
        logging.info("Checking account types for routing decision")
        
        # Check if we have both domestic and international accounts
        account_types = {tx["account_type"] for tx in csv_data["transactions"]}
        
        if "international" in account_types and "domestic" in account_types:
            # Route to both FATCA and IRS
            return "route_to_fatca"
        elif "international" in account_types:
            # Only international accounts
            return "route_to_fatca"
        else:
            # Only domestic accounts
            return "route_to_irs"
    
    def route_to_fatca_function(**context: Any) -> dict[str, Any]:
        """Produce FATCA reports for international accounts."""
        csv_data = context["task_instance"].xcom_pull(task_ids="read_csv")
        logging.info("Generating FATCA reports for international accounts")
        
        # Filter international accounts
        international_tx = [tx for tx in csv_data["transactions"] if tx["account_type"] == "international"]
        
        fatca_report = {
            "report_type": "FATCA",
            "generated_at": datetime.datetime.utcnow().isoformat(),
            "transactions": international_tx,
            "total_amount": sum(tx["amount"] for tx in international_tx),
        }
        
        logging.info(f"Generated FATCA report with {len(international_tx)} transactions")
        return fatca_report
    
    def route_to_irs_function(**context: Any) -> dict[str, Any]:
        """Produce IRS reports for domestic accounts."""
        csv_data = context["task_instance"].xcom_pull(task_ids="read_csv")
        logging.info("Generating IRS reports for domestic accounts")
        
        # Filter domestic accounts
        domestic_tx = [tx for tx in csv_data["transactions"] if tx["account_type"] == "domestic"]
        
        irs_report = {
            "report_type": "IRS",
            "generated_at": datetime.datetime.utcnow().isoformat(),
            "transactions": domestic_tx,
            "total_amount": sum(tx["amount"] for tx in domestic_tx),
        }
        
        logging.info(f"Generated IRS report with {len(domestic_tx)} transactions")
        return irs_report
    
    def archive_reports_function(**context: Any) -> str:
        """Archive all generated regulatory reports."""
        # Pull reports from both branches if they exist
        fatca_report = context["task_instance"].xcom_pull(task_ids="route_to_fatca")
        irs_report = context["task_instance"].xcom_pull(task_ids="route_to_irs")
        
        archived_reports = []
        
        if fatca_report:
            logging.info("Archiving FATCA report")
            archived_reports.append(fatca_report)
        
        if irs_report:
            logging.info("Archiving IRS report")
            archived_reports.append(irs_report)
        
        # Mock archiving to object storage
        archive_location = f"s3://secure-archive/reports/{datetime.datetime.utcnow().strftime('%Y/%m/%d')}/"
        logging.info(f"Archived {len(archived_reports)} reports to {archive_location}")
        
        return f"Successfully archived {len(archived_reports)} reports"
    
    # Define tasks
    read_csv = PythonOperator(
        task_id="read_csv",
        python_callable=read_csv_function,
    )
    
    account_check = BranchPythonOperator(
        task_id="account_check",
        python_callable=account_check_function,
    )
    
    route_to_fatca = PythonOperator(
        task_id="route_to_fatca",
        python_callable=route_to_fatca_function,
    )
    
    route_to_irs = PythonOperator(
        task_id="route_to_irs",
        python_callable=route_to_irs_function,
    )
    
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