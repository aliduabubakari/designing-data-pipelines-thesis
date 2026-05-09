from prefect import flow, task
from prefect.tasks import task_inputs
from prefect import get_run_logger
from prefect.futures import wait
from prefect.blocks.system import Secret
from prefect.blocks.notifications import EmailNotificationBlock
from prefect.context import get_run_context
from prefect_database import DatabaseConnector
from prefect_http import HTTPClient
import time
import datetime
from typing import Any

# Placeholder for external workflow trigger mechanism (to be implemented per orchestrator)
def trigger_external_workflow(workflow_id: str, wait_for_completion: bool, **kwargs) -> Any:
    logger = get_run_logger()
    logger.info(f"Triggering external workflow: {workflow_id}")
    # Implementation depends on orchestrator (e.g., Airflow, Prefect Cloud, etc.)
    # This is a mock implementation
    return {"status": "success"}

# Placeholder for database query execution
def execute_sql_query(query: str, database: str = "dwh") -> Any:
    logger = get_run_logger()
    logger.info(f"Executing SQL query on {database}: {query}")
    # Implementation depends on database connector
    # This is a mock implementation
    return True

@task(retries=0)
def get_load_id() -> str:
    logger = get_run_logger()
    load_id = f"load_{int(time.time())}"
    logger.info(f"Generated load_id: {load_id}")
    return load_id

@task(retries=0)
def workflow_registration(load_id: str) -> bool:
    logger = get_run_logger()
    logger.info(f"Registering workflow session with load_id: {load_id}")
    # Implement registration logic here
    return True

@task(retries=0)
def end(load_id: str) -> bool:
    logger = get_run_logger()
    logger.info(f"Finalizing workflow session with load_id: {load_id}")
    # Implement finalization logic here
    return True

@task
def wait_for_l2_full_load() -> bool:
    logger = get_run_logger()
    query = "select * from md.dwh_flag where flag_cd = 'l1_to_l2_load_successfull' and bussines_date = current_date - 1"
    poke_interval = 60
    while True:
        result = execute_sql_query(query)
        if result:
            logger.info("L2 full load flag detected.")
            return True
        logger.info("L2 full load flag not yet available. Waiting...")
        time.sleep(poke_interval)

@task
def wait_for_success_end() -> bool:
    logger = get_run_logger()
    # This is a simplified implementation; actual external workflow polling would be orchestrator-specific
    poke_interval = 100
    execution_delta = datetime.timedelta(days=1)
    target_time = datetime.datetime.now() - execution_delta
    logger.info(f"Waiting for previous successful execution completion since {target_time}")
    # Mock implementation: wait for a fixed time then return True
    time.sleep(10)  # Simulate waiting
    return True

@task(retries=0)
def run_sys_kill_all_session_pg() -> bool:
    logger = get_run_logger()
    result = trigger_external_workflow("sys_kill_all_session_pg", wait_for_completion=True)
    return result.get("status") == "success"

@task(retries=0)
def run_wf_data_preparation_for_reports() -> bool:
    logger = get_run_logger()
    result = trigger_external_workflow("wf_data_preparation_for_reports", wait_for_completion=True)
    return result.get("status") == "success"

@task(retries=0)
def load_ds_client_segmentation() -> bool:
    logger = get_run_logger()
    result = trigger_external_workflow("l1_to_l2_p_load_data_ds_client_segmentation_full", wait_for_completion=True)
    return result.get("status") == "success"

@task(retries=0)
def send_flg_to_sap() -> bool:
    logger = get_run_logger()
    # Placeholder: Read from table wk_export.ds_client_segmentation_last_v
    # and send flag to SAP via HTTP request
    sap_url = "https://sap_conn/api/flag"
    # Mock implementation
    logger.info("Sending completion flag to SAP system.")
    return True

@task
def email_on_failure():
    logger = get_run_logger()
    try:
        email_block = EmailNotificationBlock.load("default")
        email_block.notify(
            subject="Airflow DAG Execution Failure",
            body="The workflow WF_MAIN_DATASETS_LOAD_L2_TO_L2 has failed.",
            to="test@gmail.com"
        )
        logger.info("Failure email sent.")
    except Exception as e:
        logger.error(f"Failed to send email notification: {e}")

@flow(name="WF_MAIN_DATASETS_LOAD_L2_TO_L2")
def main_flow():
    try:
        wait_l2 = wait_for_l2_full_load.submit()
        load_id_task = get_load_id.submit(wait_for=wait_l2)
        reg_task = workflow_registration.submit(load_id_task)
        wait_success = wait_for_success_end.submit(wait_for=reg_task)
        kill_sessions = run_sys_kill_all_session_pg.submit(wait_for=wait_success)
        
        # Parallel execution branches
        prep_reports_future = run_wf_data_preparation_for_reports.submit(wait_for=kill_sessions)
        load_segmentation_future = load_ds_client_segmentation.submit(wait_for=kill_sessions)
        
        # Wait for segmentation load to complete before sending flag to SAP
        load_segmentation_result = load_segmentation_future.result()
        send_sap_flag = send_flg_to_sap.submit(wait_for=load_segmentation_result)
        
        # Wait for both branches to complete
        prep_reports_result = prep_reports_future.result()
        send_sap_result = send_sap_flag.result()
        
        # Finalize workflow
        end_task = end.submit(load_id_task, wait_for=[prep_reports_result, send_sap_result])
        end_task.result()
        
    except Exception as e:
        logger = get_run_logger()
        logger.error(f"Workflow failed: {e}")
        email_on_failure.submit()
        raise

if __name__ == "__main__":
    # Manual execution - scheduling would be configured via deployment
    main_flow()