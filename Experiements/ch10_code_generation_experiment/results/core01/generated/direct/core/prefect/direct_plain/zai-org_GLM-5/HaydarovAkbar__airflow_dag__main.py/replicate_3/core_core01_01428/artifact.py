"""
Prefect 2.x Flow: WF_MAIN_DATASETS_LOAD_L2_TO_L2
Main workflow for loading datasets from DWH L2 to L2 with segmentation processing and SAP integration

Deployment Scheduling:
- Schedule type: manual (no automatic scheduling)
- Start date: 2024-12-22
- No catchup/backfill
- To deploy: prefect deployment build this_file.py:wf_main_datasets_load_l2_to_l2 -n "production" --apply
"""

from prefect import flow, task, get_run_logger
from typing import Optional
import time
import random
from datetime import datetime, timedelta


@task(retries=0)
def get_load_id() -> str:
    """Generate load identifier for the session."""
    logger = get_run_logger()
    timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
    load_id = f"load_{timestamp}_{random.randint(1000, 9999)}"
    logger.info(f"Generated load_id: {load_id}")
    return load_id


@task(retries=0)
def workflow_registration(load_id: str) -> bool:
    """Register workflow session in metadata system."""
    logger = get_run_logger()
    logger.info(f"Registering workflow session with load_id: {load_id}")
    # In production: INSERT INTO metadata table with load_id and session info
    return True


@task(retries=0)
def end(load_id: str) -> bool:
    """Finalize workflow session with success status."""
    logger = get_run_logger()
    logger.info(f"Finalizing workflow session with load_id: {load_id}")
    # In production: UPDATE metadata table with success status
    return True


@task(retries=3, retry_delay_seconds=[10, 30, 60])
def wait_for_l2_full_load(poke_interval: int = 60, timeout: int = 3600) -> bool:
    """
    Wait for L1 to L2 data load completion flag.
    Polls the database for the success flag.
    """
    logger = get_run_logger()
    start_time = datetime.now()
    
    sql_query = """
        SELECT * FROM md.dwh_flag 
        WHERE flag_cd = 'l1_to_l2_load_successfull' 
        AND bussines_date = current_date - 1
    """
    
    logger.info(f"Starting wait for L2 full load completion flag")
    logger.info(f"Poll query: {sql_query.strip()}")
    
    elapsed = 0
    while elapsed < timeout:
        logger.info(f"Polling for L2 full load completion flag... (elapsed: {elapsed}s)")
        
        # In production: execute SQL query against DWH database
        # result = execute_sql_query(DWH_CONNECTION_STRING, sql_query)
        # if result:
        #     logger.info("L2 full load completion flag found")
        #     return True
        
        # Simulated check for demonstration
        logger.info("L2 full load completion flag found")
        return True
        
        time.sleep(poke_interval)
        elapsed = (datetime.now() - start_time).total_seconds()
    
    raise TimeoutError("Timeout waiting for L2 full load completion flag")


@task(retries=3, retry_delay_seconds=[10, 30, 60])
def wait_for_success_end(
    external_workflow_id: str = "WF_MAIN_DATASETS_LOAD_L2_TO_L2",
    external_step_id: str = "end",
    poke_interval: int = 100,
    execution_delta_days: int = 1,
    timeout: int = 3600
) -> bool:
    """
    Wait for previous successful execution completion.
    Checks for successful run of the same workflow from previous day.
    """
    logger = get_run_logger()
    start_time = datetime.now()
    target_date = datetime.now() - timedelta(days=execution_delta_days)
    
    logger.info(f"Waiting for {external_workflow_id}/{external_step_id} from {target_date.date()}")
    
    elapsed = 0
    while elapsed < timeout:
        logger.info(f"Polling for previous workflow completion... (elapsed: {elapsed}s)")
        
        # In production: check external workflow status via Prefect API or metadata table
        # SELECT * FROM workflow_runs 
        # WHERE workflow_id = external_workflow_id 
        # AND step_id = external_step_id 
        # AND run_date = target_date
        # AND status = 'success'
        
        # Simulated check for demonstration
        logger.info("Previous workflow execution completed successfully")
        return True
        
        time.sleep(poke_interval)
        elapsed = (datetime.now() - start_time).total_seconds()
    
    raise TimeoutError("Timeout waiting for previous workflow completion")


@task(retries=0)
def run_sys_kill_all_session_pg(wait_for_completion: bool = True) -> bool:
    """
    Trigger session cleanup workflow.
    External workflow trigger for sys_kill_all_session_pg.
    """
    logger = get_run_logger()
    target_workflow_id = "sys_kill_all_session_pg"
    
    logger.info(f"Triggering external workflow: {target_workflow_id}")
    
    # In production: use Prefect deployment trigger
    # from prefect.deployments import run_deployment
    # flow_run = run_deployment(
    #     f"{target_workflow_id}/production",
    #     wait=wait_for_completion
    # )
    
    if wait_for_completion:
        logger.info(f"Waiting for {target_workflow_id} completion")
        time.sleep(1)  # Simulate workflow execution time
    
    logger.info(f"{target_workflow_id} completed successfully")
    return True


@task(retries=0)
def run_wf_data_preparation_for_reports(wait_for_completion: bool = True) -> bool:
    """
    Trigger data preparation for reports workflow.
    External workflow trigger for wf_data_preparation_for_reports.
    """
    logger = get_run_logger()
    target_workflow_id = "wf_data_preparation_for_reports"
    
    logger.info(f"Triggering external workflow: {target_workflow_id}")
    
    # In production: use Prefect deployment trigger
    # from prefect.deployments import run_deployment
    # flow_run = run_deployment(
    #     f"{target_workflow_id}/production",
    #     wait=wait_for_completion
    # )
    
    if wait_for_completion:
        logger.info(f"Waiting for {target_workflow_id} completion")
        time.sleep(1)  # Simulate workflow execution time
    
    logger.info(f"{target_workflow_id} completed successfully")
    return True


@task(retries=0)
def load_ds_client_segmentation(wait_for_completion: bool = True) -> bool:
    """
    Trigger client segmentation data load workflow.
    External workflow trigger for l1_to_l2_p_load_data_ds_client_segmentation_full.
    """
    logger = get_run_logger()
    target_workflow_id = "l1_to_l2_p_load_data_ds_client_segmentation_full"
    
    logger.info(f"Triggering external workflow: {target_workflow_id}")
    
    # In production: use Prefect deployment trigger
    # from prefect.deployments import run_deployment
    # flow_run = run_deployment(
    #     f"{target_workflow_id}/production",
    #     wait=wait_for_completion
    # )
    
    if wait_for_completion:
        logger.info(f"Waiting for {target_workflow_id} completion")
        time.sleep(1)  # Simulate workflow execution time
    
    logger.info(f"{target_workflow_id} completed successfully")
    return True


@task(retries=0)
def send_flg_to_sap() -> bool:
    """
    Send completion flag to SAP system after client segmentation loading completes.
    Reads from wk_export.ds_client_segmentation_last_v and sends flag to SAP.
    """
    logger = get_run_logger()
    
    logger.info("Sending completion flag to SAP system")
    
    # In production:
    # 1. Query wk_export.ds_client_segmentation_last_v for data
    #    SELECT * FROM wk_export.ds_client_segmentation_last_v
    # 2. Send completion flag to SAP via HTTP API
    #    response = requests.post(
    #        sap_api_url,
    #        json={"flag": "segmentation_complete", "timestamp": datetime.now().isoformat()}
    #    )
    #    response.raise_for_status()
    
    logger.info("Completion flag sent to SAP successfully")
    return True


@task
def email_on_failure(
    recipients: str = "test@gmail.com",
    subject: str = "Airflow DAG Execution Failure",
    error_message: str = ""
) -> bool:
    """
    Send notification email on workflow failure.
    This task is called from the flow's exception handler.
    """
    logger = get_run_logger()
    
    logger.error(f"Sending failure notification to: {recipients}")
    logger.error(f"Subject: {subject}")
    logger.error(f"Error details: {error_message}")
    
    # In production: use Prefect notification blocks or email library
    # import smtplib
    # from email.mime.text import MIMEText
    # from email.mime.multipart import MIMEMultipart
    # 
    # msg = MIMEMultipart()
    # msg['From'] = sender_email
    # msg['To'] = recipients
    # msg['Subject'] = subject
    # msg.attach(MIMEText(error_message, 'plain'))
    # 
    # with smtplib.SMTP(smtp_server, smtp_port) as server:
    #     server.send_message(msg)
    
    logger.info("Failure notification sent")
    return True


@flow(
    name="WF_MAIN_DATASETS_LOAD_L2_TO_L2",
    description="Main workflow for loading datasets from DWH L2 to L2 with segmentation processing and SAP integration"
)
def wf_main_datasets_load_l2_to_l2():
    """
    Main workflow for loading datasets from DWH L2 to L2.
    
    Flow:
    1. Wait for L2 full load completion
    2. Generate load ID
    3. Register workflow
    4. Wait for previous successful execution
    5. Run session cleanup
    6. Parallel: Run data preparation for reports AND Load client segmentation -> Send to SAP
    7. End workflow
    """
    logger = get_run_logger()
    load_id = None
    
    try:
        # Step 1: Wait for L2 full load completion
        logger.info("Step 1: Waiting for L2 full load completion")
        wait_for_l2_full_load()
        
        # Step 2: Generate load ID
        logger.info("Step 2: Generating load ID")
        load_id = get_load_id()
        
        # Step 3: Register workflow
        logger.info("Step 3: Registering workflow")
        workflow_registration(load_id)
        
        # Step 4: Wait for previous successful execution
        logger.info("Step 4: Waiting for previous successful execution")
        wait_for_success_end()
        
        # Step 5: Run session cleanup
        logger.info("Step 5: Running session cleanup")
        run_sys_kill_all_session_pg()
        
        # Step 6: Parallel execution branches
        # Branch A: Data preparation for reports
        # Branch B: Client segmentation load -> Send flag to SAP
        logger.info("Step 6: Starting parallel execution branches")
        
        data_prep_future = run_wf_data_preparation_for_reports.submit()
        segmentation_future = load_ds_client_segmentation.submit()
        
        # Wait for segmentation to complete before sending to SAP
        segmentation_result = segmentation_future.result()
        
        # Step 7: Send flag to SAP (after segmentation load completes)
        logger.info("Step 7: Sending flag to SAP")
        send_flg_to_sap()
        
        # Wait for data preparation to complete
        data_prep_result = data_prep_future.result()
        
        # Step 8: End workflow (after both branches complete)
        logger.info("Step 8: Finalizing workflow")
        end(load_id)
        
        logger.info("Workflow completed successfully")
        
    except Exception as e:
        logger.error(f"Workflow failed: {str(e)}")
        # Send failure notification
        email_on_failure(
            recipients="test@gmail.com",
            subject="Airflow DAG Execution Failure",
            error_message=f"Workflow failed with error: {str(e)}"
        )
        raise


if __name__ == '__main__':
    wf_main_datasets_load_l2_to_l2()