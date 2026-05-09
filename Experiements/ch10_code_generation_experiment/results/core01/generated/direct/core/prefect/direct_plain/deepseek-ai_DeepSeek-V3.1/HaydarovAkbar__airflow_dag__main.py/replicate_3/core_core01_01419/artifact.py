from prefect import flow, task
from prefect.tasks import task_inputs
from prefect import get_run_logger
from typing import Any
import time
import requests
import subprocess
import sqlalchemy
from sqlalchemy import text
from datetime import datetime, timedelta
from prefect.blocks.system import Secret
from prefect.context import get_run_context

# Database connection setup (assuming DWH connection details are stored as secrets)
def get_dwh_connection():
    # In practice, use Prefect secrets or blocks for connection details
    # This is a placeholder implementation
    db_user = Secret.load("dwh-user").get()
    db_password = Secret.load("dwh-password").get()
    db_host = Secret.load("dwh-host").get()
    db_name = Secret.load("dwh-database").get()
    return f"postgresql://{db_user}:{db_password}@{db_host}/{db_name}"

@task(retries=0)
def get_load_id() -> str:
    """Generate load identifier for the session."""
    logger = get_run_logger()
    load_id = f"load_{datetime.now().strftime('%Y%m%d_%H%M%S')}"
    logger.info(f"Generated load ID: {load_id}")
    return load_id

@task(retries=0)
def workflow_registration(load_id: str) -> bool:
    """Register workflow session in metadata system."""
    logger = get_run_logger()
    # Implementation would connect to metadata DB and register the workflow
    logger.info(f"Registered workflow session with ID: {load_id}")
    return True

@task(retries=0)
def end(load_id: str) -> bool:
    """Finalize workflow session with success status."""
    logger = get_run_logger()
    # Implementation would update metadata system with success status
    logger.info(f"Workflow {load_id} completed successfully")
    return True

@task
def wait_for_l2_full_load() -> bool:
    """Wait for L1 to L2 data load completion flag."""
    logger = get_run_logger()
    poke_interval = 60
    engine = sqlalchemy.create_engine(get_dwh_connection())
    
    while True:
        try:
            with engine.connect() as conn:
                result = conn.execute(text(
                    "SELECT * FROM md.dwh_flag WHERE flag_cd = 'l1_to_l2_load_successfull' "
                    "AND bussines_date = CURRENT_DATE - INTERVAL '1 day'"
                ))
                if result.fetchone():
                    logger.info("L2 full load completed detected")
                    return True
        except Exception as e:
            logger.warning(f"Query failed: {e}")
        
        logger.info("L2 full load not yet completed, waiting...")
        time.sleep(poke_interval)

@task
def wait_for_success_end() -> bool:
    """Wait for previous successful execution completion."""
    logger = get_run_logger()
    poke_interval = 100
    
    # This would typically query Prefect's API or database for previous run status
    # For demonstration, we'll simulate waiting
    time.sleep(poke_interval)
    logger.info("Previous execution completion detected")
    return True

@task(retries=0)
def run_sys_kill_all_session_pg() -> bool:
    """Trigger session cleanup workflow."""
    logger = get_run_logger()
    # Implementation would trigger the external workflow
    # Using subprocess as placeholder for external workflow trigger
    try:
        result = subprocess.run(
            ["python", "-m", "sys_kill_all_session_pg"],
            capture_output=True,
            text=True,
            check=True
        )
        logger.info("Session cleanup workflow completed successfully")
        return True
    except subprocess.CalledProcessError as e:
        logger.error(f"Session cleanup workflow failed: {e}")
        return False

@task(retries=0)
def run_wf_data_preparation_for_reports() -> bool:
    """Trigger data preparation for reports workflow."""
    logger = get_run_logger()
    # Implementation would trigger the external workflow with pool constraints
    try:
        result = subprocess.run(
            ["python", "-m", "wf_data_preparation_for_reports"],
            capture_output=True,
            text=True,
            check=True
        )
        logger.info("Data preparation workflow completed successfully")
        return True
    except subprocess.CalledProcessError as e:
        logger.error(f"Data preparation workflow failed: {e}")
        return False

@task(retries=0)
def load_ds_client_segmentation() -> bool:
    """Trigger client segmentation data load workflow."""
    logger = get_run_logger()
    # Implementation would trigger the external workflow
    try:
        result = subprocess.run(
            ["python", "-m", "l1_to_l2_p_load_data_ds_client_segmentation_full"],
            capture_output=True,
            text=True,
            check=True
        )
        logger.info("Client segmentation load completed successfully")
        return True
    except subprocess.CalledProcessError as e:
        logger.error(f"Client segmentation load failed: {e}")
        return False

@task(retries=0)
def send_flg_to_sap() -> bool:
    """Send completion flag to SAP system."""
    logger = get_run_logger()
    # Implementation would extract data from the view and send to SAP
    try:
        # Placeholder for SAP HTTP API call
        sap_url = "https://sap-system.com/api/completion"
        response = requests.post(sap_url, json={"status": "completed"})
        response.raise_for_status()
        logger.info("Completion flag sent to SAP successfully")
        return True
    except Exception as e:
        logger.error(f"Failed to send completion flag to SAP: {e}")
        return False

@task
def email_on_failure():
    """Send notification email on workflow failure."""
    logger = get_run_logger()
    # Implementation would send email using Prefect notifications or SMTP
    recipients = "test@gmail.com"
    subject = "Airflow DAG Execution Failure"
    logger.error(f"Workflow failed - would send email to {recipients} with subject: {subject}")
    # Actual email sending implementation would go here

@flow(name="WF_MAIN_DATASETS_LOAD_L2_TO_L2")
def main_workflow():
    """Main workflow for loading datasets from DWH L2 to L2."""
    
    # Wait for L2 full load completion
    wait_success = wait_for_l2_full_load.submit()
    wait_success.result()
    
    # Generate load ID and register workflow
    load_id = get_load_id.submit().result()
    workflow_registration.submit(load_id).result()
    
    # Wait for previous successful execution
    wait_previous = wait_for_success_end.submit()
    wait_previous.result()
    
    # Run session cleanup
    cleanup_success = run_sys_kill_all_session_pg.submit()
    cleanup_success.result()
    
    # Execute parallel branches
    data_prep_future = run_wf_data_preparation_for_reports.submit()
    segmentation_future = load_ds_client_segmentation.submit()
    
    # Wait for both branches to complete
    data_prep_success = data_prep_future.result()
    segmentation_success = segmentation_future.result()
    
    # Send flag to SAP after segmentation completes
    if segmentation_success:
        sap_success = send_flg_to_sap.submit()
        sap_success.result()
    
    # Finalize workflow
    if data_prep_success and segmentation_success:
        end.submit(load_id)
    else:
        email_on_failure.submit()

if __name__ == "__main__":
    # Manual execution - for deployment scheduling would use Prefect deployment patterns
    main_workflow()