import time
from datetime import datetime, timedelta
from typing import Dict, Any

import requests
from dagster import (
    op,
    job,
    In,
    Out,
    Nothing,
    OpExecutionContext,
    configurable,
    DagsterRunFailureSensorContext,
    RunFailureSensorContext,
    run_failure_sensor,
    DefaultSensorStatus,
)


@configurable
def database_resource(init_context) -> Dict[str, Any]:
    """Database connection resource stub."""
    return {
        "connection_string": "postgresql://user:pass@localhost:5432/dwh",
    }


@configurable
def http_client_resource(init_context) -> requests.Session:
    """HTTP client resource for SAP communication."""
    session = requests.Session()
    session.headers.update({"Content-Type": "application/json"})
    return session


@configurable
def workflow_trigger_resource(init_context) -> Dict[str, Any]:
    """Workflow trigger resource stub."""
    return {
        "base_url": "http://workflow-service:8080/api/v1",
    }


@op(required_resource_keys={"database"})
def wait_for_l2_full_load(context: OpExecutionContext) -> Nothing:
    """Wait for L1 to L2 data load completion flag."""
    context.log.info("Waiting for L1 to L2 data load completion flag...")
    
    poke_interval = 60
    max_attempts = 1440  # 24 hours max wait
    
    for attempt in range(max_attempts):
        # Simulate SQL query check
        # In real implementation: SELECT * FROM md.dwh_flag WHERE flag_cd = 'l1_to_l2_load_successfull' AND bussines_date = current_date - 1
        context.log.info(f"Checking L1 to L2 load flag (attempt {attempt + 1})")
        
        # Simulate flag check - replace with actual SQL query
        flag_found = attempt >= 5  # Simulate finding flag after 5 attempts
        
        if flag_found:
            context.log.info("L1 to L2 load completion flag found!")
            return Nothing
        
        time.sleep(poke_interval)
    
    raise Exception("Timeout waiting for L1 to L2 load completion flag")


@op
def get_load_id(context: OpExecutionContext) -> str:
    """Generate load identifier for the session."""
    load_id = f"LOAD_{datetime.now().strftime('%Y%m%d_%H%M%S')}"
    context.log.info(f"Generated load_id: {load_id}")
    return load_id


@op
def workflow_registration(context: OpExecutionContext, load_id: str) -> str:
    """Register workflow session in metadata system."""
    context.log.info(f"Registering workflow session with load_id: {load_id}")
    # Simulate workflow registration
    return load_id


@op(required_resource_keys={"database"})
def wait_for_success_end(context: OpExecutionContext) -> Nothing:
    """Wait for previous successful execution completion."""
    context.log.info("Waiting for previous successful execution completion...")
    
    poke_interval = 100
    execution_delta = timedelta(days=1)
    max_attempts = 864  # 24 hours max wait
    
    for attempt in range(max_attempts):
        # Simulate checking external workflow status
        context.log.info(f"Checking external workflow status (attempt {attempt + 1})")
        
        # Simulate condition check - replace with actual workflow status check
        workflow_completed = attempt >= 3  # Simulate completion after 3 attempts
        
        if workflow_completed:
            context.log.info("Previous workflow execution completed successfully!")
            return Nothing
        
        time.sleep(poke_interval)
    
    raise Exception("Timeout waiting for previous workflow execution completion")


@op(required_resource_keys={"workflow_trigger"})
def run_sys_kill_all_session_pg(context: OpExecutionContext) -> Nothing:
    """Trigger session cleanup workflow."""
    context.log.info("Triggering sys_kill_all_session_pg workflow...")
    
    # Simulate external workflow trigger
    # In real implementation: POST to workflow trigger endpoint
    context.log.info("sys_kill_all_session_pg workflow triggered successfully")
    return Nothing


@op(required_resource_keys={"workflow_trigger"})
def run_wf_data_preparation_for_reports(context: OpExecutionContext) -> Nothing:
    """Trigger data preparation for reports workflow."""
    context.log.info("Triggering wf_data_preparation_for_reports workflow...")
    
    # Simulate external workflow trigger with pool configuration
    # In real implementation: POST to workflow trigger endpoint with pool config
    context.log.info("wf_data_preparation_for_reports workflow triggered successfully")
    return Nothing


@op(required_resource_keys={"workflow_trigger"})
def load_ds_client_segmentation(context: OpExecutionContext) -> Nothing:
    """Trigger client segmentation data load workflow."""
    context.log.info("Triggering l1_to_l2_p_load_data_ds_client_segmentation_full workflow...")
    
    # Simulate external workflow trigger
    # In real implementation: POST to workflow trigger endpoint
    context.log.info("Client segmentation workflow triggered successfully")
    return Nothing


@op(required_resource_keys={"http_client"})
def send_flg_to_sap(context: OpExecutionContext) -> Nothing:
    """Send completion flag to SAP system after client segmentation loading completes."""
    context.log.info("Sending completion flag to SAP system...")
    
    # Simulate reading from wk_export.ds_client_segmentation_last_v
    # In real implementation: Query the view and send data to SAP
    sap_payload = {
        "flag": "client_segmentation_complete",
        "timestamp": datetime.now().isoformat(),
        "source": "wk_export.ds_client_segmentation_last_v"
    }
    
    # Simulate HTTP request to SAP
    # In real implementation: POST to SAP endpoint
    context.log.info(f"Sending to SAP: {sap_payload}")
    context.log.info("Flag sent to SAP successfully")
    return Nothing


@op
def end(context: OpExecutionContext, load_id: str) -> str:
    """Finalize workflow session with success status."""
    context.log.info(f"Finalizing workflow session {load_id} with success status")
    # Simulate workflow finalization
    return load_id


@op(required_resource_keys={"http_client"})
def email_on_failure(context: OpExecutionContext, load_id: str) -> Nothing:
    """Send notification email on workflow failure."""
    context.log.info(f"Sending failure notification for load_id: {load_id}")
    
    # Simulate email notification
    email_payload = {
        "to": "test@gmail.com",
        "subject": "Airflow DAG Execution Failure",
        "body": f"Workflow WF_MAIN_DATASETS_LOAD_L2_TO_L2 failed for load_id: {load_id}"
    }
    
    # In real implementation: Send email via SMTP or notification service
    context.log.info(f"Email notification sent: {email_payload}")
    return Nothing


@job(
    resource_defs={
        "database": database_resource,
        "http_client": http_client_resource,
        "workflow_trigger": workflow_trigger_resource,
    }
)
def wf_main_datasets_load_l2_to_l2():
    """Main workflow for loading datasets from DWH L2 to L2 with segmentation processing and SAP integration."""
    
    # Initial wait and setup
    wait_for_l2_full_load_result = wait_for_l2_full_load()
    load_id = get_load_id()
    workflow_registration_result = workflow_registration(load_id)
    
    # Wait for previous execution
    wait_for_success_end_result = wait_for_success_end()
    
    # Trigger session cleanup
    cleanup_result = run_sys_kill_all_session_pg()
    
    # Parallel execution paths
    data_prep_result = run_wf_data_preparation_for_reports()
    segmentation_result = load_ds_client_segmentation()
    
    # Send flag to SAP after segmentation
    sap_result = send_flg_to_sap()
    
    # Finalize workflow
    end_result = end(load_id)
    
    # Define dependencies
    wait_for_l2_full_load_result >> get_load_id
    get_load_id >> workflow_registration_result
    workflow_registration_result >> wait_for_success_end_result
    wait_for_success_end_result >> cleanup_result
    cleanup_result >> [data_prep_result, segmentation_result]
    segmentation_result >> sap_result
    data_prep_result >> end_result
    sap_result >> end_result
    end_result >> email_on_failure(load_id)


if __name__ == "__main__":
    wf_main_datasets_load_l2_to_l2.execute_in_process()