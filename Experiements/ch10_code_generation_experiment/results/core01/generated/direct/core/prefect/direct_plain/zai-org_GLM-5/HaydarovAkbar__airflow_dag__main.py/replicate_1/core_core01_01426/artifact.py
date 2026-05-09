from prefect import flow, task
import time
import logging
from datetime import datetime, timedelta
from typing import Optional

# Configure logging
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

# Database connection settings (would be configured via Prefect blocks in production)
DWH_CONNECTION_STRING = "postgresql://user:password@localhost:5432/dwh"
SAP_API_ENDPOINT = "http://sap-system/api/flags"


@task(retries=0)
def get_load_id() -> str:
    """Generate load identifier for the session."""
    load_id = f"load_{datetime.now().strftime('%Y%m%d_%H%M%S')}"
    logger.info(f"Generated load_id: {load_id}")
    return load_id


@task(retries=0)
def workflow_registration(load_id: str) -> bool:
    """Register workflow session in metadata system."""
    logger.info(f"Registering workflow session with load_id: {load_id}")
    # In production, this would insert into metadata tables
    return True


@task(retries=0)
def end(load_id: str) -> bool:
    """Finalize workflow session with success status."""
    logger.info(f"Finalizing workflow session with load_id: {load_id}")
    return True


@task
def wait_for_l2_full_load(poke_interval: int = 60) -> bool:
    """
    Wait for L1 to L2 data load completion flag.
    Polls until the flag is found in md.dwh_flag table.
    """
    query = """
        SELECT * FROM md.dwh_flag 
        WHERE flag_cd = 'l1_to_l2_load_successfull' 
        AND bussines_date = current_date - 1
    """
    logger.info("Waiting for L2 full load completion flag...")
    logger.info(f"Executing query: {query.strip()}")
    
    # Simulate polling loop (in production, would execute actual SQL)
    max_attempts = 10
    for attempt in range(max_attempts):
        logger.info(f"Polling attempt {attempt + 1}/{max_attempts}")
        # In production: execute query and check for results
        # result = execute_sql_query(DWH_CONNECTION_STRING, query)
        # if result:
        #     logger.info("L2 full load flag detected")
        #     return True
        time.sleep(poke_interval)
    
    logger.info("L2 full load completion flag detected (simulated)")
    return True


@task
def wait_for_success_end(poke_interval: int = 100) -> bool:
    """
    Wait for previous successful execution completion.
    Checks external workflow WF_MAIN_DATASETS_LOAD_L2_TO_L2 end step status.
    """
    external_workflow_id = "WF_MAIN_DATASETS_LOAD_L2_TO_L2"
    external_step_id = "end"
    execution_delta = timedelta(days=1)
    
    logger.info(f"Waiting for previous successful execution of {external_workflow_id}")
    logger.info(f"Checking step: {external_step_id}, execution delta: {execution_delta}")
    
    # Simulate polling for external workflow status
    max_attempts = 10
    for attempt in range(max_attempts):
        logger.info(f"Checking external workflow status, attempt {attempt + 1}/{max_attempts}")
        # In production: check external workflow status via API
        # status = check_external_workflow_status(external_workflow_id, external_step_id, execution_delta)
        # if status == "success":
        #     logger.info("Previous execution completed successfully")
        #     return True
        time.sleep(poke_interval)
    
    logger.info("Previous execution completed successfully (simulated)")
    return True


@task(retries=0)
def run_sys_kill_all_session_pg() -> bool:
    """
    Trigger session cleanup workflow.
    External workflow trigger for sys_kill_all_session_pg.
    """
    target_workflow_id = "sys_kill_all_session_pg"
    logger.info(f"Triggering external workflow: {target_workflow_id}")
    
    # In production: trigger external workflow and wait for completion
    # Example using subprocess or Prefect deployment trigger:
    # subprocess.run(["prefect", "deployment", "run", target_workflow_id], check=True)
    logger.info(f"External workflow {target_workflow_id} completed successfully (simulated)")
    return True


@task(retries=0)
def run_wf_data_preparation_for_reports() -> bool:
    """
    Trigger data preparation for reports workflow.
    External workflow trigger for wf_data_preparation_for_reports.
    """
    target_workflow_id = "wf_data_preparation_for_reports"
    pool = "dwh_l2"
    pool_slots = 1
    
    logger.info(f"Triggering external workflow: {target_workflow_id}")
    logger.info(f"Pool: {pool}, Pool slots: {pool_slots}")
    
    # In production: trigger external workflow and wait for completion
    # Example: trigger_external_workflow(target_workflow_id, wait=True, pool=pool, pool_slots=pool_slots)
    logger.info(f"External workflow {target_workflow_id} completed successfully (simulated)")
    return True


@task
def email_on_failure(
    recipients: str = "test@gmail.com",
    subject: str = "Airflow DAG Execution Failure",
    error_message: str = ""
) -> bool:
    """
    Send notification email on workflow failure.
    Triggered on failure condition.
    """
    logger.error(f"Sending failure notification to {recipients}")
    logger.error(f"Subject: {subject}")
    logger.error(f"Error details: {error_message}")
    
    # In production: send actual email via SMTP or notification service
    # Example using Prefect notifications or email library:
    # import smtplib
    # from email.mime.text import MIMEText
    # msg = MIMEText(error_message)
    # msg['Subject'] = subject
    # msg['To'] = recipients
    # smtp.send_message(msg)
    
    logger.info("Failure notification sent (simulated)")
    return True


@task(retries=0)
def load_ds_client_segmentation() -> bool:
    """
    Trigger client segmentation data load workflow.
    External workflow trigger for l1_to_l2_p_load_data_ds_client_segmentation_full.
    """
    target_workflow_id = "l1_to_l2_p_load_data_ds_client_segmentation_full"
    logger.info(f"Triggering external workflow: {target_workflow_id}")
    
    # In production: trigger external workflow and wait for completion
    logger.info(f"External workflow {target_workflow_id} completed successfully (simulated)")
    return True


@task(retries=0)
def send_flg_to_sap() -> bool:
    """
    Send completion flag to SAP system.
    Reads from wk_export.ds_client_segmentation_last_v and sends to SAP.
    """
    table_name = "wk_export.ds_client_segmentation_last_v"
    logger.info(f"Reading data from {table_name}")
    logger.info("Sending completion flag to SAP system")
    
    # In production: query wk_export.ds_client_segmentation_last_v
    # and send results to SAP via HTTP API
    # Example:
    # data = execute_sql_query(DWH_CONNECTION_STRING, f"SELECT * FROM {table_name}")
    # response = requests.post(SAP_API_ENDPOINT, json=data)
    
    logger.info("Completion flag sent to SAP system successfully (simulated)")
    return True


@flow(name="WF_MAIN_DATASETS_LOAD_L2_TO_L2", on_failure=email_on_failure)
def main_datasets_load_l2_to_l2():
    """
    Main workflow for loading datasets from DWH L2 to L2
    with segmentation processing and SAP integration.
    
    Scheduling: Manual trigger
    Start date: 2024-12-22
    No catchup/backfill
    
    For deployment scheduling, use:
    prefect deployment build wf_main_datasets_load_l2_to_l2.py:main_datasets_load_l2_to_l2 \
        -n "WF_MAIN_DATASETS_LOAD_L2_TO_L2" --apply
    """
    # Step 1: Wait for L2 full load completion flag
    wait_for_l2_full_load()
    
    # Step 2: Generate load identifier for the session
    load_id = get_load_id()
    
    # Step 3: Register workflow session in metadata system
    workflow_registration(load_id)
    
    # Step 4: Wait for previous successful execution completion
    wait_for_success_end()
    
    # Step 5: Trigger session cleanup workflow
    run_sys_kill_all_session_pg()
    
    # Step 6: Parallel execution of two branches
    # Branch 1: Data preparation for reports
    # Branch 2: Client segmentation processing -> SAP integration
    reports_future = run_wf_data_preparation_for_reports.submit()
    segmentation_future = load_ds_client_segmentation.submit()
    
    # Wait for segmentation to complete, then send flag to SAP
    segmentation_result = segmentation_future.result()
    send_flg_to_sap()
    
    # Wait for reports branch to complete
    reports_result = reports_future.result()
    
    # Step 7: Finalize workflow session with success status
    end(load_id)
    
    logger.info("Workflow WF_MAIN_DATASETS_LOAD_L2_TO_L2 completed successfully")


if __name__ == '__main__':
    # Local execution entry point
    # For deployment with manual scheduling:
    # prefect deployment build wf_main_datasets_load_l2_to_l2.py:main_datasets_load_l2_to_l2 \
    #     -n "WF_MAIN_DATASETS_LOAD_L2_TO_L2" \
    #     --description "Main workflow for loading datasets from DWH L2 to L2" \
    #     --apply
    main_datasets_load_l2_to_l2()