import datetime
import logging
from typing import Any, Dict, List

from airflow import DAG
from airflow.operators.python import PythonOperator, BranchPythonOperator
from airflow.utils.task_group import TaskGroup

# Default arguments for the DAG
default_args = {
    "owner": "airflow",
    "depends_on_past": False,
    "start_date": datetime.datetime(2024, 1, 1),
    "retries": 2,
    "retry_delay": datetime.timedelta(minutes=5),
    "email_on_failure": False,
    "email_on_retry": False,
}

# Define the DAG
with DAG(
    dag_id="regulatory_report_router",
    default_args=default_args,
    description="Route financial transactions to FATCA or IRS reporting and archive reports",
    schedule_interval="@daily",
    catchup=False,
    tags=["finance", "regulatory", "branch_merge"],
) as dag:

    # Step 1: read_csv
    def read_csv_func(**kwargs) -> List[Dict[str, Any]]:
        """
        Read financial transaction CSV file and return processed data.
        In a real implementation, this would read from actual filesystem.
        """
        logging.info("Reading financial transaction CSV file")
        # Simulate reading CSV data
        # In production, use pandas.read_csv or similar
        csv_data = [
            {"transaction_id": "T001", "account_type": "international", "amount": 1000},
            {"transaction_id": "T002", "account_type": "domestic", "amount": 500},
            {"transaction_id": "T003", "account_type": "international", "amount": 750},
        ]
        kwargs["ti"].xcom_push(key="csv_data_processed", value=csv_data)
        return csv_data

    read_csv_task = PythonOperator(
        task_id="read_csv",
        python_callable=read_csv_func,
        retries=2,
        retry_delay=datetime.timedelta(minutes=5),
    )

    # Step 2: account_check - Branching decision
    def account_check_func(**kwargs) -> str:
        """
        Determine routing based on transaction account type.
        Returns the next task ID to execute.
        """
        ti = kwargs["ti"]
        csv_data = ti.xcom_pull(task_ids="read_csv", key="csv_data_processed")
        
        if not csv_data:
            logging.error("No CSV data available for routing decision")
            return "route_to_irs"  # Default fallback
        
        # Analyze account types to decide which branch to take
        # In this example, we check if there are any international accounts
        has_international = any(
            transaction.get("account_type") == "international" 
            for transaction in csv_data
        )
        has_domestic = any(
            transaction.get("account_type") == "domestic" 
            for transaction in csv_data
        )
        
        # Push routing decision for logging/debugging
        routing_decision = {
            "has_international": has_international,
            "has_domestic": has_domestic,
            "timestamp": datetime.datetime.now().isoformat()
        }
        ti.xcom_push(key="routing_decision", value=routing_decision)
        
        # Determine which branches to execute
        if has_international and has_domestic:
            return ["route_to_fatca", "route_to_irs"]
        elif has_international:
            return "route_to_fatca"
        else:
            return "route_to_irs"

    account_check_task = BranchPythonOperator(
        task_id="account_check",
        python_callable=account_check_func,
        retries=2,
        retry_delay=datetime.timedelta(minutes=5),
    )

    # Step 3: route_to_fatca
    def route_to_fatca_func(**kwargs) -> Dict[str, Any]:
        """
        Produce FATCA reports for international accounts.
        In a real implementation, this would integrate with FATCA regulatory system.
        """
        ti = kwargs["ti"]
        csv_data = ti.xcom_pull(task_ids="read_csv", key="csv_data_processed")
        
        # Filter international transactions
        international_transactions = [
            t for t in csv_data 
            if t.get("account_type") == "international"
        ]
        
        logging.info(f"Processing {len(international_transactions)} international transactions for FATCA")
        
        # Simulate FATCA report generation
        fatca_report = {
            "report_type": "FATCA",
            "transactions_processed": len(international_transactions),
            "generated_at": datetime.datetime.now().isoformat(),
            "total_amount": sum(t.get("amount", 0) for t in international_transactions)
        }
        
        ti.xcom_push(key="fatca_report_generated", value=fatca_report)
        return fatca_report

    route_to_fatca_task = PythonOperator(
        task_id="route_to_fatca",
        python_callable=route_to_fatca_func,
        retries=2,
        retry_delay=datetime.timedelta(minutes=5),
    )

    # Step 4: route_to_irs
    def route_to_irs_func(**kwargs) -> Dict[str, Any]:
        """
        Produce IRS reports for domestic accounts.
        In a real implementation, this would integrate with IRS regulatory system.
        """
        ti = kwargs["ti"]
        csv_data = ti.xcom_pull(task_ids="read_csv", key="csv_data_processed")
        
        # Filter domestic transactions
        domestic_transactions = [
            t for t in csv_data 
            if t.get("account_type") == "domestic"
        ]
        
        logging.info(f"Processing {len(domestic_transactions)} domestic transactions for IRS")
        
        # Simulate IRS report generation
        irs_report = {
            "report_type": "IRS",
            "transactions_processed": len(domestic_transactions),
            "generated_at": datetime.datetime.now().isoformat(),
            "total_amount": sum(t.get("amount", 0) for t in domestic_transactions)
        }
        
        ti.xcom_push(key="irs_report_generated", value=irs_report)
        return irs_report

    route_to_irs_task = PythonOperator(
        task_id="route_to_irs",
        python_callable=route_to_irs_func,
        retries=2,
        retry_delay=datetime.timedelta(minutes=5),
    )

    # Step 5: archive_reports
    def archive_reports_func(**kwargs) -> Dict[str, Any]:
        """
        Archive all generated regulatory reports.
        In a real implementation, this would upload to object storage.
        """
        ti = kwargs["ti"]
        
        # Pull both reports (one might be None if that branch wasn't executed)
        fatca_report = ti.xcom_pull(task_ids="route_to_fatca", key="fatca_report_generated")
        irs_report = ti.xcom_pull(task_ids="route_to_irs", key="irs_report_generated")
        
        reports_to_archive = []
        if fatca_report:
            reports_to_archive.append(fatca_report)
        if irs_report:
            reports_to_archive.append(irs_report)
        
        logging.info(f"Archiving {len(reports_to_archive)} regulatory reports")
        
        # Simulate archiving to object storage
        archive_result = {
            "archived_at": datetime.datetime.now().isoformat(),
            "reports_archived": len(reports_to_archive),
            "archive_location": "secure_archive_bucket/regulatory_reports/",
            "report_types": [r.get("report_type") for r in reports_to_archive]
        }
        
        ti.xcom_push(key="reports_archived", value=archive_result)
        return archive_result

    archive_reports_task = PythonOperator(
        task_id="archive_reports",
        python_callable=archive_reports_func,
        retries=2,
        retry_delay=datetime.timedelta(minutes=5),
        trigger_rule="none_failed_or_skipped",  # Run even if one branch was skipped
    )

    # Define task dependencies
    read_csv_task >> account_check_task
    account_check_task >> [route_to_fatca_task, route_to_irs_task]
    [route_to_fatca_task, route_to_irs_task] >> archive_reports_task