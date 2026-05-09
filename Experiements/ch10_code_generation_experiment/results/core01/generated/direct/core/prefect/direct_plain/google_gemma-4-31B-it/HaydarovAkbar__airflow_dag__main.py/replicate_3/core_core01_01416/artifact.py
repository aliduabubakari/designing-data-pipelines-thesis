import time
import uuid
import requests
import subprocess
from prefect import flow, task, get_run_logger

@task
def wait_for_l2_full_load():
    logger = get_run_logger()
    query = "select * from md.dwh_flag where flag_cd = 'l1_to_l2_load_successfull' and bussines_date = current_date - 1"
    poke_interval = 60
    logger.info(f"Polling for L2 full load completion using query: {query}")
    # Simulation of wait_poll mechanism
    while True:
        # In a real scenario, execute sql_query against DWH database
        success = True  # Mocking successful poll
        if success:
            logger.info("L2 full load completion flag detected.")
            break
        time.sleep(poke_interval)

@task
def get_load_id():
    logger = get_run_logger()
    load_id = str(uuid.uuid4())
    logger.info(f"Generated load identifier: {load_id}")
    return load_id

@task
def workflow_registration(load_id):
    logger = get_run_logger()
    logger.info(f"Registering workflow session in metadata system for load_id: {load_id}")
    # Simulation of registration logic
    return True

@task
def wait_for_success_end():
    logger = get_run_logger()
    external_workflow_id = "WF_MAIN_DATASETS_LOAD_L2_TO_L2"
    poke_interval = 100
    logger.info(f"Waiting for previous successful execution of {external_workflow_id} (step: end)")
    # Simulation of wait_poll mechanism
    while True:
        success = True  # Mocking successful poll
        if success:
            logger.info("Previous execution success confirmed.")
            break
        time.sleep(poke_interval)

@task
def run_sys_kill_all_session_pg():
    logger = get_run_logger()
    target_workflow_id = "sys_kill_all_session_pg"
    logger.info(f"Triggering external workflow: {target_workflow_id}")
    # Simulation of external_workflow_trigger
    return True

@task
def run_wf_data_preparation_for_reports():
    logger = get_run_logger()
    target_workflow_id = "wf_data_preparation_for_reports"
    logger.info(f"Triggering external workflow: {target_workflow_id} with pool dwh_l2")
    # Simulation of external_workflow_trigger
    return True

@task
def load_ds_client_segmentation():
    logger = get_run_logger()
    target_workflow_id = "l1_to_l2_p_load_data_ds_client_segmentation_full"
    logger.info(f"Triggering external workflow: {target_workflow_id}")
    # Simulation of external_workflow_trigger
    return True

@task
def send_flg_to_sap(table_name):
    logger = get_run_logger()
    logger.info(f"Sending completion flag to SAP system based on table: {table_name}")
    # Simulation of http_request to SAP
    # requests.post("https://sap_conn/api", data={"status": "complete", "table": table_name})
    return True

@task
def end(load_id):
    logger = get_run_logger()
    logger.info(f"Finalizing workflow session for load_id: {load_id} with success status")
    return True

@task
def email_on_failure():
    logger = get_run_logger()
    recipients = "test@gmail.com"
    subject = "Airflow DAG Execution Failure"
    logger.error(f"Sending notification email to {recipients}: {subject}")
    # Simulation of notification mechanism
    return True

@flow(name="WF_MAIN_DATASETS_LOAD_L2_TO_L2")
def main_datasets_load_flow():
    """
    Main workflow for loading datasets from DWH L2 to L2 with segmentation processing and SAP integration.
    Scheduling: Manual (Start Date: 2024-12-22). 
    To schedule in Prefect, use: flow.serve(cron="...") or a Deployment schedule.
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
        end(load_id)
        
    except Exception as e:
        email_on_failure()
        raise e

if __name__ == "__main__":
    main_datasets_load_flow()