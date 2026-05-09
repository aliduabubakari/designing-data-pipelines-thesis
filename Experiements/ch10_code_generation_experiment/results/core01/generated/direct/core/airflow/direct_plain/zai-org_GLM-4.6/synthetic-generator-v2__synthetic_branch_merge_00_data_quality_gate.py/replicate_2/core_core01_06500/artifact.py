from __future__ import annotations

import pendulum
from airflow.models.dag import DAG
from airflow.operators.python import PythonOperator, BranchPythonOperator
from airflow.operators.email import EmailOperator
from airflow.sensors.filesystem import FileSensor
from airflow.utils.trigger_rule import TriggerRule

# Default arguments for the DAG
default_args = {
    "owner": "data-quality-team",
    "retries": 1,
    "retry_delay": pendulum.duration(minutes=5),
}

# File path for the input CSV
INPUT_FILE_PATH = "/data/raw/customers_{{ ds_nodash }}.csv"


def ingest_csv_function(**context):
    """Ingest CSV data from the source location."""
    import pandas as pd
    
    # Get the file path from the sensor or use the default
    file_path = context["task_instance"].xcom_pull(task_ids="wait_for_csv_file") or INPUT_FILE_PATH
    
    # Read the CSV file
    df = pd.read_csv(file_path)
    
    # Store the data in XCom for downstream tasks
    context["task_instance"].xcom_push(key="ingest_data", value=df.to_dict("records"))
    
    print(f"Successfully ingested {len(df)} records from {file_path}")
    return df.to_dict("records")


def quality_check_function(**context):
    """Calculate data quality score and determine routing decision."""
    import random
    
    # Get the ingested data
    data = context["task_instance"].xcom_pull(task_ids="ingest_csv", key="ingest_data")
    
    if not data:
        raise ValueError("No data found from ingest_csv task")
    
    # Simulate quality check (in real implementation, this would be actual quality logic)
    # For demo purposes, randomly decide quality
    quality_score = random.uniform(0.5, 1.0)
    quality_threshold = 0.8
    
    print(f"Quality score: {quality_score:.2f}, Threshold: {quality_threshold}")
    
    # Store the decision
    decision = "production" if quality_score >= quality_threshold else "quarantine"
    context["task_instance"].xcom_push(key="quality_decision", value=decision)
    
    print(f"Routing decision: {decision}")
    return decision


def decide_quality_branch(**context):
    """Branch function to route to production or quarantine based on quality check."""
    decision = context["task_instance"].xcom_pull(task_ids="quality_check", key="quality_decision")
    
    if decision == "production":
        return "production_load"
    else:
        return "quarantine_and_alert"


def production_load_function(**context):
    """Load high-quality records to production destination."""
    # Get the ingested data
    data = context["task_instance"].xcom_pull(task_ids="ingest_csv", key="ingest_data")
    
    if not data:
        raise ValueError("No data found from ingest_csv task")
    
    # Simulate production load (in real implementation, this would load to production DB/system)
    print(f"Loading {len(data)} records to production...")
    
    # Simulate processing time
    import time
    time.sleep(2)
    
    status = {"loaded_records": len(data), "status": "success"}
    context["task_instance"].xcom_push(key="production_load_status", value=status)
    
    print("Production load completed successfully")
    return status


def quarantine_and_alert_function(**context):
    """Move low-quality records to quarantine area."""
    # Get the ingested data
    data = context["task_instance"].xcom_pull(task_ids="ingest_csv", key="ingest_data")
    
    if not data:
        raise ValueError("No data found from ingest_csv task")
    
    # Simulate quarantine process (in real implementation, this would move to quarantine storage)
    print(f"Moving {len(data)} records to quarantine...")
    
    # Simulate processing time
    import time
    time.sleep(2)
    
    status = {"quarantined_records": len(data), "status": "success"}
    context["task_instance"].xcom_push(key="quarantine_status", value=status)
    
    print("Quarantine process completed successfully")
    return status


def cleanup_function(**context):
    """Clean up temporary resources after processing."""
    # Get statuses from both possible paths
    production_status = context["task_instance"].xcom_pull(task_ids="production_load", key="production_load_status")
    quarantine_status = context["task_instance"].xcom_pull(task_ids="quarantine_and_alert", key="quarantine_status")
    
    # Determine which path was taken
    if production_status:
        print(f"Cleaning up after production load: {production_status}")
    elif quarantine_status:
        print(f"Cleaning up after quarantine: {quarantine_status}")
    
    # Simulate cleanup (in real implementation, this would clean temp files, connections, etc.)
    import time
    time.sleep(1)
    
    status = {"status": "success", "timestamp": pendulum.now().isoformat()}
    context["task_instance"].xcom_push(key="cleanup_status", value=status)
    
    print("Cleanup completed successfully")
    return status


with DAG(
    dag_id="synthetic-generator-v2__synthetic_branch_merge_00_data_quality_gate",
    dag_display_name="data_quality_gate",
    default_args=default_args,
    schedule_interval="@daily",
    start_date=pendulum.datetime(2024, 1, 1, tz="UTC"),
    catchup=False,
    tags=["data-quality", "branch-merge", "batch"],
    doc_md="""
    ### Data Quality Gate Pipeline
    
    This pipeline ingests customer CSV data, assesses its quality, and routes it either to 
    production loading or quarantine based on quality thresholds. It includes email 
    notifications for quarantined data and cleanup after processing.
    
    **Topology Pattern**: branch_merge
    **Business Domain**: data_quality
    """,
) as dag:
    
    # Wait for the input CSV file to be available
    wait_for_csv_file = FileSensor(
        task_id="wait_for_csv_file",
        filepath=INPUT_FILE_PATH,
        poke_interval=60,
        timeout=3600,
        mode="reschedule",
        doc_md="Wait for the raw customer CSV file to be available",
    )
    
    # Ingest the CSV data
    ingest_csv = PythonOperator(
        task_id="ingest_csv",
        python_callable=ingest_csv_function,
        doc_md="Load raw customer CSV data from the source location",
    )
    
    # Perform quality check
    quality_check = PythonOperator(
        task_id="quality_check",
        python_callable=quality_check_function,
        doc_md="Calculate data-quality score and produce routing decision",
    )
    
    # Branch operator to decide the next path
    quality_branch = BranchPythonOperator(
        task_id="quality_branch",
        python_callable=decide_quality_branch,
        doc_md="Route to production or quarantine based on quality assessment",
    )
    
    # Production load path
    production_load = PythonOperator(
        task_id="production_load",
        python_callable=production_load_function,
        doc_md="Load high-quality records to the production destination",
    )
    
    # Quarantine path
    quarantine_and_alert = PythonOperator(
        task_id="quarantine_and_alert",
        python_callable=quarantine_and_alert_function,
        doc_md="Move low-quality records into quarantine area for follow-up",
    )
    
    # Send alert email for quarantined data
    send_alert_email = EmailOperator(
        task_id="send_alert_email",
        to="data-stewards@company.com",
        subject="Data Quality Alert - Customer Data",
        html_content="""
        <h3>Data Quality Alert</h3>
        <p>The customer data batch for {{ ds }} has been quarantined due to quality issues.</p>
        <p>Please review the quarantined records and take appropriate action.</p>
        <p>Timestamp: {{ execution_date }}</p>
        """,
        doc_md="Notify data stewards that the batch was quarantined",
    )
    
    # Cleanup task (runs after either path)
    cleanup = PythonOperator(
        task_id="cleanup",
        python_callable=cleanup_function,
        trigger_rule=TriggerRule.NONE_FAILED_MIN_ONE_SUCCESS,
        doc_md="Remove temporary resources after either branch completes",
    )
    
    # Define the task dependencies
    wait_for_csv_file >> ingest_csv >> quality_check >> quality_branch
    quality_branch >> [production_load, quarantine_and_alert]
    quarantine_and_alert >> send_alert_email
    [production_load, send_alert_email] >> cleanup