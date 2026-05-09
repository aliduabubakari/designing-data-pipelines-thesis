import datetime
import time
from typing import Any

import requests
from dagster import (
    DagsterInstance,
    Failure,
    OpExecutionContext,
    RetryPolicy,
    job,
    op,
    resource,
)

# Minimal resource stubs
@resource
def dwh_resource(_):
    # Dummy database connection
    return {"conn": None}

@resource
def sap_conn_resource(_):
    # Dummy SAP connection
    return {"base_url": "https://sap.example.com/api"}

# Helper functions for polling/checking
def check_l2_full_load_flag() -> bool:
    # Dummy implementation - in reality would query DWH
    # sql_query=select * from md.dwh_flag where flag_cd = 'l1_to_l2_load_successfull' and bussines_date = current_date - 1
    return True  # Assume flag exists for demo

def check_previous_success() -> bool:
    # Dummy implementation - would check previous execution
    return True

def trigger_external_workflow(workflow_id: str, wait_for_completion: bool) -> bool:
    # Dummy implementation - would actually trigger external workflow
    print(f"Triggering external workflow: {workflow_id}")
    if wait_for_completion:
        time.sleep(2)  # Simulate waiting
    return True

def send_email_notification(recipients: str, subject: str, message: str) -> bool:
    # Dummy email implementation
    print(f"Email to {recipients}: {subject} - {message}")
    return True

# Pipeline operations
@op
def wait_for_l2_full_load(context: OpExecutionContext) -> None:
    poke_interval = 60
    max_attempts = 100  # Safety limit

    for attempt in range(max_attempts):
        if check_l2_full_load_flag():
            context.log.info("L2 full load flag detected")
            return
        context.log.info(f"Waiting for L2 full load... attempt {attempt + 1}")
        time.sleep(poke_interval)
    
    raise Failure("Timeout waiting for L2 full load")

@op
def get_load_id(context: OpExecutionContext) -> str:
    load_id = f"load_{datetime.datetime.now().strftime('%Y%m%d_%H%M%S')}"
    context.log.info(f"Generated load ID: {load_id}")
    return load_id

@op
def workflow_registration(context: OpExecutionContext, load_id: str) -> str:
    context.log.info(f"Registering workflow with load ID: {load_id}")
    # Actual implementation would register in metadata system
    return load_id

@op
def wait_for_success_end(context: OpExecutionContext) -> None:
    poke_interval = 100
    max_attempts = 100  # Safety limit

    for attempt in range(max_attempts):
        if check_previous_success():
            context.log.info("Previous successful execution detected")
            return
        context.log.info(f"Waiting for previous success... attempt {attempt + 1}")
        time.sleep(poke_interval)
    
    raise Failure("Timeout waiting for previous successful execution")

@op(retry_policy=RetryPolicy(max_retries=0))
def run_sys_kill_all_session_pg(context: OpExecutionContext) -> bool:
    success = trigger_external_workflow("sys_kill_all_session_pg", True)
    if not success:
        raise Failure("Failed to trigger sys_kill_all_session_pg workflow")
    return success

@op(retry_policy=RetryPolicy(max_retries=0))
def run_wf_data_preparation_for_reports(context: OpExecutionContext) -> bool:
    success = trigger_external_workflow("wf_data_preparation_for_reports", True)
    if not success:
        raise Failure("Failed to trigger wf_data_preparation_for_reports workflow")
    return success

@op(retry_policy=RetryPolicy(max_retries=0))
def load_ds_client_segmentation(context: OpExecutionContext) -> bool:
    success = trigger_external_workflow("l1_to_l2_p_load_data_ds_client_segmentation_full", True)
    if not success:
        raise Failure("Failed to trigger client segmentation load workflow")
    return success

@op(retry_policy=RetryPolicy(max_retries=0))
def send_flg_to_sap(context: OpExecutionContext, sap_conn: Any) -> bool:
    # Dummy implementation - would actually send flag to SAP
    context.log.info("Sending completion flag to SAP system")
    # In reality, would use sap_conn resource to make HTTP request
    try:
        response = requests.post(f"{sap_conn['base_url']}/flags", json={"status": "complete"})
        response.raise_for_status()
        return True
    except Exception as e:
        raise Failure(f"Failed to send flag to SAP: {e}")

@op(retry_policy=RetryPolicy(max_retries=0))
def end(context: OpExecutionContext, load_id: str) -> str:
    context.log.info(f"Finalizing workflow session {load_id} with success status")
    return load_id

@op
def email_on_failure(context: OpExecutionContext) -> None:
    # This would typically be configured as a hook/alert on failure rather than a step
    send_email_notification(
        "test@gmail.com",
        "Airflow DAG Execution Failure",
        f"Workflow execution failed at {datetime.datetime.now()}"
    )

@job(
    resource_defs={
        "dwh": dwh_resource,
        "sap_conn": sap_conn_resource,
    }
)
def wf_main_datasets_load_l2_to_l2():
    load_id = get_load_id(wait_for_l2_full_load())
    registered_id = workflow_registration(load_id)
    
    wait_success = wait_for_success_end()
    cleanup_done = run_sys_kill_all_session_pg(wait_success)
    
    # Parallel execution branches
    prep_reports = run_wf_data_preparation_for_reports(cleanup_done)
    segmentation_load = load_ds_client_segmentation(cleanup_done)
    
    sap_flag = send_flg_to_sap(segmentation_load)
    final_load_id = end(registered_id)
    
    # Failure notification would be handled by Dagster's event log/alerting system
    # email_on_failure is included as op but typically configured separately

if __name__ == "__main__":
    result = wf_main_datasets_load_l2_to_l2.execute_in_process()
    if not result.success:
        email_on_failure()