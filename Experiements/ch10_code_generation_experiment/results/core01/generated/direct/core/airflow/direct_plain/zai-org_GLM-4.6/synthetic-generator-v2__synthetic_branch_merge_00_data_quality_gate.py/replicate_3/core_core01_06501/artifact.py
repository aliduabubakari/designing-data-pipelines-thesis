from __future__ import annotations

import datetime
import os
import pandas as pd
from typing import Any

from airflow.models.dag import DAG
from airflow.operators.python import PythonOperator, BranchPythonOperator
from airflow.operators.email import EmailOperator
from airflow.utils.trigger_rule import TriggerRule

# Default arguments for the DAG
default_args = {
    "owner": "data-quality-team",
    "depends_on_past": False,
    "email": ["data-team@company.com"],
    "email_on_failure": False,
    "email_on_retry": False,
    "retries": 1,
    "retry_delay": datetime.timedelta(minutes=5),
}

# File paths and constants
RAW_DATA_PATH = "/data/raw/customers_20240101.csv"
QUALITY_THRESHOLD = 0.8  # Default quality threshold (80%)


def ingest_csv(**context: Any) -> dict:
    """Load raw customer CSV data from the source location."""
    try:
        # Read the CSV file
        df = pd.read_csv(RAW_DATA_PATH)
        
        # Basic validation
        if df.empty:
            raise ValueError("CSV file is empty")
        
        # Store data in XCom
        ingest_data = {
            "record_count": len(df),
            "columns": list(df.columns),
            "sample_data": df.head().to_dict("records"),
            "file_path": RAW_DATA_PATH,
        }
        
        print(f"Successfully ingested {len(df)} records from {RAW_DATA_PATH}")
        return ingest_data
        
    except Exception as e:
        print(f"Error ingesting CSV: {str(e)}")
        raise


def quality_check(**context: Any) -> str:
    """Calculate data-quality score and produce routing decision."""
    # Get ingested data from XCom
    ti = context["ti"]
    ingest_data = ti.xcom_pull(task_ids="ingest_csv", key="return_value")
    
    if not ingest_data:
        raise ValueError("No ingested data found")
    
    # Simulate quality assessment
    # In real implementation, this would include actual quality checks
    record_count = ingest_data["record_count"]
    columns = ingest_data["columns"]
    
    # Simple quality score calculation (example logic)
    quality_score = 1.0  # Start with perfect score
    
    # Deduct points for missing required columns
    required_columns = ["customer_id", "name", "email"]
    missing_columns = [col for col in required_columns if col not in columns]
    if missing_columns:
        quality_score -= 0.3 * len(missing_columns)
    
    # Deduct points for low record count
    if record_count < 100:
        quality_score -= 0.2
    
    # Store quality decision
    quality_decision = {
        "score": quality_score,
        "threshold": QUALITY_THRESHOLD,
        "passes_quality": quality_score >= QUALITY_THRESHOLD,
        "record_count": record_count,
        "issues": missing_columns if missing_columns else [],
    }
    
    print(f"Quality Score: {quality_score:.2f} (Threshold: {QUALITY_THRESHOLD})")
    
    # Return the next task to execute
    if quality_score >= QUALITY_THRESHOLD:
        return "production_load"
    else:
        return "quarantine_and_alert"


def production_load(**context: Any) -> dict:
    """Load high-quality records to the production destination."""
    # Get ingested data from XCom
    ti = context["ti"]
    ingest_data = ti.xcom_pull(task_ids="ingest_csv", key="return_value")
    
    if not ingest_data:
        raise ValueError("No ingested data found")
    
    # Simulate production load
    record_count = ingest_data["record_count"]
    
    # In real implementation, this would load to production database/system
    print(f"Loading {record_count} records to production...")
    
    # Simulate processing time
    import time
    time.sleep(2)
    
    production_load_status = {
        "loaded_records": record_count,
        "load_timestamp": datetime.datetime.now().isoformat(),
        "status": "success",
    }
    
    print(f"Successfully loaded {record_count} records to production")
    return production_load_status


def quarantine_and_alert(**context: Any) -> dict:
    """Move low-quality records into a quarantine area for follow-up."""
    # Get ingested data from XCom
    ti = context["ti"]
    ingest_data = ti.xcom_pull(task_ids="ingest_csv", key="return_value")
    
    if not ingest_data:
        raise ValueError("No ingested data found")
    
    # Simulate quarantine process
    record_count = ingest_data["record_count"]
    file_path = ingest_data["file_path"]
    
    # In real implementation, this would move files to quarantine location
    quarantine_path = f"/data/quarantine/{os.path.basename(file_path)}"
    
    print(f"Moving {record_count} records to quarantine: {quarantine_path}")
    
    # Simulate processing time
    import time
    time.sleep(1)
    
    quarantine_status = {
        "quarantined_records": record_count,
        "quarantine_path": quarantine_path,
        "quarantine_timestamp": datetime.datetime.now().isoformat(),
        "status": "quarantined",
    }
    
    print(f"Successfully quarantined {record_count} records")
    return quarantine_status


def cleanup(**context: Any) -> dict:
    """Remove temporary resources after either branch completes."""
    # Get status from both possible branches
    ti = context["ti"]
    
    # Try to get production status (might not exist)
    production_status = ti.xcom_pull(task_ids="production_load", key="return_value")
    
    # Try to get quarantine status (might not exist)
    quarantine_status = ti.xcom_pull(task_ids="quarantine_and_alert", key="return_value")
    
    # Determine which path was taken
    if production_status:
        print("Cleaning up after production load...")
        loaded_records = production_status.get("loaded_records", 0)
        print(f"Cleaned up after loading {loaded_records} records")
    elif quarantine_status:
        print("Cleaning up after quarantine...")
        quarantined_records = quarantine_status.get("quarantined_records", 0)
        print(f"Cleaned up after quarantining {quarantined_records} records")
    else:
        print("No previous status found, performing generic cleanup")
    
    # Simulate cleanup operations
    import time
    time.sleep(1)
    
    cleanup_status = {
        "cleanup_timestamp": datetime.datetime.now().isoformat(),
        "status": "completed",
    }
    
    print("Cleanup completed successfully")
    return cleanup_status


with DAG(
    dag_id="synthetic-generator-v2__synthetic_branch_merge_00_data_quality_gate",
    default_args=default_args,
    description="Data Quality Gate Pipeline - Ingest CSV, assess quality, route to production or quarantine",
    schedule_interval="@daily",
    start_date=datetime.datetime(2024, 1, 1),
    catchup=False,
    tags=["data-quality", "branch-merge", "customer-data"],
) as dag:
    
    # Task 1: Ingest CSV
    ingest_csv_task = PythonOperator(
        task_id="ingest_csv",
        python_callable=ingest_csv,
        doc_md="Load raw customer CSV data from the source location",
    )
    
    # Task 2: Quality Check with branching
    quality_check_task = BranchPythonOperator(
        task_id="quality_check",
        python_callable=quality_check,
        doc_md="Calculate data-quality score and produce routing decision",
    )
    
    # Task 3a: Production Load (if quality passes)
    production_load_task = PythonOperator(
        task_id="production_load",
        python_callable=production_load,
        doc_md="Load high-quality records to the production destination",
    )
    
    # Task 3b: Quarantine and Alert (if quality fails)
    quarantine_and_alert_task = PythonOperator(
        task_id="quarantine_and_alert",
        python_callable=quarantine_and_alert,
        doc_md="Move low-quality records into a quarantine area for follow-up",
    )
    
    # Task 4: Send Alert Email (only on quarantine path)
    send_alert_email_task = EmailOperator(
        task_id="send_alert_email",
        to="data-stewards@company.com",
        subject="Data Quality Alert - Customer Data",
        html_content="""
        <h3>Data Quality Alert</h3>
        <p>The customer data batch has been quarantined due to quality issues.</p>
        <p>Please review the quarantined data and take appropriate action.</p>
        <p>Timestamp: {{ ts }}</p>
        """,
        doc_md="Notify data stewards that the batch was quarantined",
    )
    
    # Task 5: Cleanup (convergence point)
    cleanup_task = PythonOperator(
        task_id="cleanup",
        python_callable=cleanup,
        trigger_rule=TriggerRule.NONE_FAILED_MIN_ONE_SUCCESS,
        doc_md="Remove temporary resources after either branch completes",
    )
    
    # Define dependencies
    ingest_csv_task >> quality_check_task
    quality_check_task >> [production_load_task, quarantine_and_alert_task]
    quarantine_and_alert_task >> send_alert_email_task
    production_load_task >> cleanup_task
    send_alert_email_task >> cleanup_task