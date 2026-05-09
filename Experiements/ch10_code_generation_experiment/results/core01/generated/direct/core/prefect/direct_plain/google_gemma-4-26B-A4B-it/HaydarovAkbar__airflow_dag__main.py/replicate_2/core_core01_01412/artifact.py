import time
import logging
from datetime import datetime, timedelta
from prefect import flow, task

# Configure logging
logger = logging.getLogger(__name__)

@task
def wait_for_l2_full_load():
    """
    Mechanism: wait_poll
    Objective: Wait for L1 to L2 data load completion flag
    """
    sql_query = "select * from md.dwh_flag where flag_cd = 'l1_to_l2_load_successfull' and bussines_date = current_date - 1"
    poke_interval = 60
    logger.info(f"Polling for L2 load completion with query: {sql_query}")
    
    # Simulating polling loop
    while True:
        # In a real scenario, execute sql_query against DWH database
        # For this implementation, we simulate a successful poll
        success = True 
        if success:
            logger.info("L2 full load flag detected.")
            break
        time.sleep(poke_interval)

@task
def get_load_id():
    """
    Mechanism: python_callable
    Objective: Generate load identifier for the session
    """
    load_id = f"LOAD_{datetime.now().strftime('%Y%m%d_%H%M%S')}"
    logger.info(f"Generated load_id: {load_id}")
    return load_id

@task
def workflow_registration(load_id: str):
    """
    Mechanism: python_callable
    Objective: Register workflow session in metadata system
    """
    logger.info(f"Registering workflow session for load_id: {load_id}")
    return True

@task
def wait_for_success_end(external_workflow_id: str, external_step_id: str):
    """
    Mechanism: wait_poll
    Objective: Wait for previous successful execution completion
    """
    poke_interval = 100
    logger.info(f"Waiting for {external_workflow_id} step {external_step_id} to complete.")
    
    # Simulating polling for external workflow status
    while True:
        # In real scenario, check Prefect API or external metadata
        success = True
        if success:
            logger.info("Previous workflow execution verified.")
            break
        time.sleep(poke_interval)

@task
def run_sys_kill_all_session_pg():
    """
    Mechanism: external_workflow_trigger
    Objective: Trigger session cleanup workflow
    """
    target_workflow_id = "sys_kill_all_session_pg"
    logger.info(f"Triggering external workflow: {target_workflow_id}")
    # Simulate waiting for completion
    return True

@task
def run_wf_data_preparation_for_reports():
    """
    Mechanism: external_workflow_trigger
    Objective: Trigger data preparation for reports workflow
    """
    target_workflow_id = "wf_data_preparation_for_reports"
    logger.info(f"Triggering {target_workflow_id} in pool dwh_l2")
    # Simulate waiting for completion
    return True

@task
def load_ds_client_segmentation():
    """
    Mechanism: external_workflow_trigger
    Objective: Trigger client segmentation data load workflow
    """
    target_workflow_id = "l1_to_l2_p_load_data_ds_client_segmentation_full"
    logger.info(f"Triggering {target_workflow_id}")
    # Simulate waiting for completion
    return True

@task
def send_flg_to_sap():
    """
    Mechanism: python_callable
    Objective: Send completion flag to SAP system
    """
    table = "wk_export.ds_client_segmentation_last_v"
    logger.info(f"Sending completion flag to SAP for table: {table}")
    # Simulate HTTP request to SAP
    return True

@task
def end_workflow(load_id: str):
    """
    Mechanism: python_callable
    Objective: Finalize workflow session with success status
    """
    logger.info(f"Finalizing workflow session for load_id: {load_id} with status: SUCCESS")
    return True

@task
def email_on_failure(load_id: str):
    """
    Mechanism: notification
    Objective: Send notification email on workflow failure
    """
    recipients = "test@gmail.com"
    subject = "Airflow DAG Execution Failure"
    logger.error(f"Sending failure email to {recipients}. Subject: {subject}. Load ID: {load_id}")

@flow(name="WF_MAIN_DATASETS_LOAD_L2_TO_L2")
def wf_main_datasets_load_l2_to_l2():
    """
    Main workflow for loading datasets from DWH L2 to L2 with segmentation processing and SAP integration.
    Schedule: Manual (Deployment scheduling would be configured via Prefect Cloud/Server UI)
    """
    load_id = None
    try:
        # 1. Wait for L2 load
        wait_for_l2_full_load()

        # 2. Get Load ID
        load_id = get_load_id()

        # 3. Register Workflow
        workflow_registration(load_id)

        # 4. Wait for previous success
        wait_for_success_end(
            external_workflow_id="WF_MAIN_DATASETS_LOAD_L2_TO_L2", 
            external_step_id="end"
        )

        # 5. Cleanup (Blocking)
        run_sys_kill_all_session_pg()

        # 6. Parallel Execution Branching
        # Branch A: Data Preparation
        # Branch B: Client Segmentation -> SAP
        prep_task = run_wf_data_preparation_for_reports.submit()
        
        seg_task = load_ds_client_segmentation.submit()
        
        # Ensure segmentation completes before SAP
        seg_result = seg_task.result()
        if seg_result:
            send_flg_to_sap()

        # Wait for both branches to finish
        prep_task.result()

        # 7. Finalize
        end_workflow(load_id)

    except Exception as e:
        logger.error(f"Workflow failed: {e}")
        if load_id:
            email_on_failure(load_id)
        raise e

if __name__ == "__main__":
    # Manual execution
    wf_main_datasets_load_l2_to_l2()