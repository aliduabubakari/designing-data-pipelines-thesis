import time
import subprocess
import requests
from datetime import datetime, timedelta
from typing import Any, Dict

from dagster import (
    op,
    job,
    In,
    Out,
    Nothing,
    OpExecutionContext,
    RetryPolicy,
    resource,
    Config,
    get_dagster_logger,
)
from dagster._utils.test import wrap_op_in_graph_and_execute

# Minimal configuration classes
class WaitForL2FullLoadConfig(Config):
    poke_interval: int = 60

class WaitForSuccessEndConfig(Config):
    poke_interval: int = 100
    execution_delta_days: int = 1

class ExternalWorkflowTriggerConfig(Config):
    target_workflow_id: str
    wait_for_completion: bool = True

class RunWfDataPreparationConfig(ExternalWorkflowTriggerConfig):
    pool: str = "dwh_l2"
    pool_slots: int = 1

class EmailOnFailureConfig(Config):
    recipients: str = "test@gmail.com"
    subject: str = "Airflow DAG Execution Failure"

# Minimal resource stubs
@resource
def dwh_resource(_):
    """Minimal DWH database resource."""
    return {"connection": "dwh_connection"}

@resource
def sap_conn_resource(_):
    """Minimal SAP HTTP API resource."""
    return {"base_url": "https://sap.example.com/api"}

# Pipeline steps
@op(out={"load_id": Out(int)})
def get_load_id() -> int:
    """Generate load identifier for the session."""
    # In a real implementation, this might generate a unique ID
    return int(datetime.now().timestamp())

@op(ins={"load_id": In(int)})
def workflow_registration(context: OpExecutionContext, load_id: int) -> None:
    """Register workflow session in metadata system."""
    logger = get_dagster_logger()
    logger.info(f"Registering workflow session with load_id: {load_id}")
    # Implementation would register in metadata system
    # For minimal stub, just log
    return None

@op(ins={"load_id": In(int)})
def end(context: OpExecutionContext, load_id: int) -> None:
    """Finalize workflow session with success status."""
    logger = get_dagster_logger()
    logger.info(f"Finalizing workflow session {load_id} with success status")
    # Implementation would update metadata
    return None

@op
def wait_for_l2_full_load(context: OpExecutionContext, config: WaitForL2FullLoadConfig) -> None:
    """Wait for L1 to L2 data load completion flag."""
    logger = get_dagster_logger()
    sql_query = """
    select * from md.dwh_flag 
    where flag_cd = 'l1_to_l2_load_successfull' 
    and bussines_date = current_date - 1
    """
    
    # Minimal stub for polling
    # In real implementation, this would query the database
    logger.info(f"Polling for L2 full load completion with interval {config.poke_interval}s")
    logger.info(f"SQL query: {sql_query}")
    
    # Simulate successful condition after first check
    # In real implementation, this would loop until condition met
    time.sleep(1)  # Minimal wait for demonstration
    logger.info("L2 full load condition met")
    return None

@op
def wait_for_success_end(context: OpExecutionContext, config: WaitForSuccessEndConfig) -> None:
    """Wait for previous successful execution completion."""
    logger = get_dagster_logger()
    external_workflow_id = "WF_MAIN_DATASETS_LOAD_L2_TO_L2"
    external_step_id = "end"
    
    logger.info(
        f"Waiting for previous execution of {external_workflow_id}.{external_step_id} "
        f"with delta {config.execution_delta_days} day(s)"
    )
    logger.info(f"Polling interval: {config.poke_interval}s")
    
    # Simulate polling
    # In real implementation, this would check external workflow status
    time.sleep(1)
    logger.info("Previous execution completed successfully")
    return None

@op
def run_sys_kill_all_session_pg(
    context: OpExecutionContext, 
    config: ExternalWorkflowTriggerConfig
) -> None:
    """Trigger session cleanup workflow."""
    logger = get_dagster_logger()
    logger.info(f"Triggering external workflow: {config.target_workflow_id}")
    logger.info(f"Wait for completion: {config.wait_for_completion}")
    
    # Minimal stub for external workflow trigger
    # In real implementation, this would call an API or use orchestrator's trigger mechanism
    if config.wait_for_completion:
        logger.info("Waiting for workflow completion...")
        time.sleep(0.5)
    
    logger.info(f"Workflow {config.target_workflow_id} completed successfully")
    return None

@op
def run_wf_data_preparation_for_reports(
    context: OpExecutionContext, 
    config: RunWfDataPreparationConfig
) -> None:
    """Trigger data preparation for reports workflow."""
    logger = get_dagster_logger()
    logger.info(f"Triggering data preparation workflow: {config.target_workflow_id}")
    logger.info(f"Pool: {config.pool}, Slots: {config.pool_slots}")
    logger.info(f"Wait for completion: {config.wait_for_completion}")
    
    # Minimal stub for external workflow trigger
    if config.wait_for_completion:
        logger.info("Waiting for workflow completion...")
        time.sleep(0.5)
    
    logger.info(f"Workflow {config.target_workflow_id} completed successfully")
    return None

@op
def email_on_failure(context: OpExecutionContext, config: EmailOnFailureConfig) -> None:
    """Send notification email on workflow failure."""
    logger = get_dagster_logger()
    # This would typically be triggered by failure hooks, but implemented as op for structure
    logger.warning(
        f"Would send failure email to: {config.recipients}\n"
        f"Subject: {config.subject}\n"
        f"Trigger condition: on_failure"
    )
    return None

@op
def load_ds_client_segmentation(
    context: OpExecutionContext, 
    config: ExternalWorkflowTriggerConfig
) -> None:
    """Trigger client segmentation data load workflow."""
    logger = get_dagster_logger()
    logger.info(f"Triggering client segmentation load: {config.target_workflow_id}")
    logger.info(f"Wait for completion: {config.wait_for_completion}")
    
    # Minimal stub for external workflow trigger
    if config.wait_for_completion:
        logger.info("Waiting for segmentation load completion...")
        time.sleep(0.5)
    
    logger.info(f"Segmentation load {config.target_workflow_id} completed successfully")
    return None

@op
def send_flg_to_sap(context: OpExecutionContext, sap_conn: Dict[str, Any]) -> None:
    """Send completion flag to SAP system after client segmentation loading completes."""
    logger = get_dagster_logger()
    
    # In real implementation, this would query the view
    # table: wk_export.ds_client_segmentation_last_v
    logger.info("Querying client segmentation view: wk_export.ds_client_segmentation_last_v")
    
    # Minimal stub for HTTP request to SAP
    sap_url = f"{sap_conn['base_url']}/flags"
    logger.info(f"Sending completion flag to SAP at {sap_url}")
    
    # In real implementation:
    # response = requests.post(sap_url, json={"flag": "segmentation_complete"})
    # response.raise_for_status()
    
    logger.info("Completion flag sent to SAP successfully")
    return None

# Define the job with dependencies
@job(
    resource_defs={
        "dwh": dwh_resource,
        "sap_conn": sap_conn_resource,
    },
    config={
        "ops": {
            "wait_for_l2_full_load": {"config": {"poke_interval": 60}},
            "wait_for_success_end": {"config": {"poke_interval": 100, "execution_delta_days": 1}},
            "run_sys_kill_all_session_pg": {
                "config": {"target_workflow_id": "sys_kill_all_session_pg", "wait_for_completion": True}
            },
            "run_wf_data_preparation_for_reports": {
                "config": {
                    "target_workflow_id": "wf_data_preparation_for_reports",
                    "wait_for_completion": True,
                    "pool": "dwh_l2",
                    "pool_slots": 1
                }
            },
            "load_ds_client_segmentation": {
                "config": {
                    "target_workflow_id": "l1_to_l2_p_load_data_ds_client_segmentation_full",
                    "wait_for_completion": True
                }
            },
            "email_on_failure": {
                "config": {"recipients": "test@gmail.com", "subject": "Airflow DAG Execution Failure"}
            },
        }
    }
)
def wf_main_datasets_load_l2_to_l2():
    """Main workflow for loading datasets from DWH L2 to L2 with segmentation processing and SAP integration."""
    
    # Define control flow based on pipeline description
    load_id = get_load_id()
    
    # Dependencies as described
    wait_result = wait_for_l2_full_load()
    workflow_registration(load_id)
    wait_success = wait_for_success_end()
    
    # Parallel execution after cleanup
    cleanup_result = run_sys_kill_all_session_pg()
    
    # Branch 1: Data preparation for reports
    data_prep_result = run_wf_data_preparation_for_reports()
    
    # Branch 2: Client segmentation load
    segmentation_result = load_ds_client_segmentation()
    sap_result = send_flg_to_sap()
    
    # End step
    end_result = end(load_id)
    
    # Failure notification (would typically be via hooks, but included as op for structure)
    email_on_failure()
    
    # Explicit dependencies
    load_id = load_id.alias("load_id_output")
    wait_result = wait_result.alias("wait_for_l2_full_load_output")
    workflow_registration_result = workflow_registration.alias("workflow_registration_output")
    wait_success = wait_success.alias("wait_for_success_end_output")
    cleanup_result = cleanup_result.alias("run_sys_kill_all_session_pg_output")
    data_prep_result = data_prep_result.alias("run_wf_data_preparation_for_reports_output")
    segmentation_result = segmentation_result.alias("load_ds_client_segmentation_output")
    sap_result = sap_result.alias("send_flg_to_sap_output")
    end_result = end_result.alias("end_output")
    email_result = email_on_failure.alias("email_on_failure_output")
    
    # Return all outputs to satisfy Dagster's requirement
    return {
        "load_id": load_id,
        "wait_for_l2_full_load": wait_result,
        "workflow_registration": workflow_registration_result,
        "wait_for_success_end": wait_success,
        "run_sys_kill_all_session_pg": cleanup_result,
        "run_wf_data_preparation_for_reports": data_prep_result,
        "load_ds_client_segmentation": segmentation_result,
        "send_flg_to_sap": sap_result,
        "end": end_result,
        "email_on_failure": email_result,
    }

if __name__ == "__main__":
    # Local execution
    result = wf_main_datasets_load_l2_to_l2.execute_in_process()
    
    if result.success:
        print("Job executed successfully!")
    else:
        print("Job execution failed!")
        print(f"Failure: {result.failure_data}")