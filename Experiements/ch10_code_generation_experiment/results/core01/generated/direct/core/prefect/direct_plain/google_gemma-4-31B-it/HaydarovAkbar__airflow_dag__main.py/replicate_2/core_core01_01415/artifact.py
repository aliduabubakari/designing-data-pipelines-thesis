import time
import uuid
import requests
import subprocess
from prefect import flow, task, get_run_logger

@task
def wait_for_l2_full_load():
    logger = get_run_logger()
    query = "select * from md.dwh_flag where flag_cd = 'l1_to_l2_load_successfull' and bussines_date = current_date - 1"
    logger.info(f"Polling for L2 full load completion. Query: {query}")
    # Mechanism: wait_poll
    # In a real scenario, this would execute the SQL query against the DWH
    # Simulating polling loop
    success = False
    while not success:
        logger.info("Checking flag status...")
        # Simulate DB check
        success = True 
        if not success:
            time.sleep(60)
    return True

@task
def get_load_id():
    logger = get_run_logger()
    load_id = str(uuid.uuid4())
    logger.info(f"Generated load_id: {load_id}")
    return load_id

@task
def workflow_registration(load_id):
    logger = get_run_logger()
    logger.info(f"Registering workflow session for load_id: {load_id}")
    # Mechanism: python_callable
    return True

@task
def wait_for_success_end():
    logger = get_run_logger()
    logger.info("Waiting for previous successful execution of WF_MAIN_DATASETS_LOAD_L2_TO_L2 (step: end)")
    # Mechanism: wait_poll
    # Simulating check for external workflow completion
    time.sleep(1) 
    return True

@task
def run_sys_kill_all_session_pg():
    logger = get_run_logger()
    logger.info("Triggering external workflow: sys_kill_all_session_pg")
    # Mechanism: external_workflow_trigger
    # Simulating trigger and wait_for_completion=true
    return True

@task
def run_wf_data_preparation_for_reports():
    logger = get_run_logger()
    logger.info("Triggering external workflow: wf_data_preparation_for_reports (Pool: dwh_l2)")
    # Mechanism: external_workflow_trigger
    return True

@task
def load_ds_client_segmentation():
    logger = get_run_logger()
    logger.info("Triggering external workflow: l1_to_l2_p_load_data_ds_client_segmentation_full")
    # Mechanism: external_workflow_trigger
    return True

@task
def send_flg_to_sap(table_name):
    logger = get_run_logger()
    logger.info(f"Sending completion flag to SAP for table: {table_name}")
    # Mechanism: python_callable / http_request
    # Simulating SAP API call
    # requests.post("https://sap_conn/api", json={"table": table_name, "status": "complete"})
    return True

@task
def end_workflow(load_id):
    logger = get_run_logger()
    logger.info(f"Finalizing workflow session for load_id: {load_id} with success status")
    return True

@task
def email_on_failure():
    logger = get_run_logger()
    logger.error("Sending failure notification to test@gmail.com: Airflow DAG Execution Failure")
    # Mechanism: notification
    return True

@flow(name="WF_MAIN_DATASETS_LOAD_L2_TO_L2")
def main_datasets_load_l2_to_l2():
    """
    Main workflow for loading datasets from DWH L2 to L2 with segmentation processing and SAP integration.
    Scheduling: Manual (Deployment schedule can be configured via Prefect UI/CLI)
    """
    try:
        # Sequential start
        wait_for_l2_full_load()
        load_id = get_load_id()
        workflow_registration(load_id)
        wait_for_success_end()
        
        # Cleanup step
        run_sys_kill_all_session_pg()
        
        # Parallel Execution Branch
        # Branch 1: Data Preparation for Reports
        future_reports = run_wf_data_preparation_for_reports.submit()
        
        # Branch 2: Client Segmentation -> SAP
        future_segmentation = load_ds_client_segmentation.submit()
        
        # Wait for segmentation to finish before sending flag to SAP
        segmentation_result = future_segmentation.result()
        send_flg_to_sap("wk_export.ds_client_segmentation_last_v")
        
        # Gather all parallel branches before ending
        future_reports.result()
        
        # Finalize
        end_workflow(load_id)
        
    except Exception as e:
        email_on_failure()
        raise e

if __name__ == "__main__":
    main_datasets_load_l2_to_l2()