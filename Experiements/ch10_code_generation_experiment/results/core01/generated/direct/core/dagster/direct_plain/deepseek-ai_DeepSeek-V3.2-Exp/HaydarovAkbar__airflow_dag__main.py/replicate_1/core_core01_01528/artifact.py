import time
import datetime
import subprocess
import requests
from typing import Dict, Any
from dagster import (
    op,
    job,
    In,
    Out,
    Nothing,
    OpExecutionContext,
    Failure,
    RetryPolicy,
    resource,
    Field,
    String,
    Bool,
    Int,
    make_values_resource,
    get_dagster_logger
)

logger = get_dagster_logger()

# Minimal resource stubs
@resource(config_schema={
    "dwh_connection_string": Field(String, default_value="postgresql://user:pass@localhost/dwh"),
    "sap_base_url": Field(String, default_value="https://sap.example.com/api"),
    "sap_api_key": Field(String, default_value="dummy_key"),
    "email_smtp_server": Field(String, default_value="smtp.gmail.com"),
    "email_smtp_port": Field(Int, default_value=587),
    "email_sender": Field(String, default_value="noreply@example.com"),
    "email_password": Field(String, default_value="dummy_password"),
})
def pipeline_resources(context):
    return {
        "dwh_connection_string": context.resource_config["dwh_connection_string"],
        "sap_base_url": context.resource_config["sap_base_url"],
        "sap_api_key": context.resource_config["sap_api_key"],
        "email_smtp_server": context.resource_config["email_smtp_server"],
        "email_smtp_port": context.resource_config["email_smtp_port"],
        "email_sender": context.resource_config["email_sender"],
        "email_password": context.resource_config["email_password"],
    }

@op(out=Out(str))
def get_load_id():
    """Generate load identifier for the session."""
    import uuid
    load_id = f"load_{datetime.datetime.now().strftime('%Y%m%d_%H%M%S')}_{uuid.uuid4().hex[:8]}"
    logger.info(f"Generated load_id: {load_id}")
    return load_id

@op(ins={"load_id": In(str)})
def workflow_registration(context: OpExecutionContext, load_id: str):
    """Register workflow session in metadata system."""
    logger.info(f"Registering workflow session with load_id: {load_id}")
    # Simulate registration
    time.sleep(1)
    context.log.info(f"Workflow {load_id} registered successfully")

@op(ins={"load_id": In(str)})
def end(context: OpExecutionContext, load_id: str):
    """Finalize workflow session with success status."""
    logger.info(f"Finalizing workflow session {load_id} with success status")
    # Simulate finalization
    time.sleep(1)
    context.log.info(f"Workflow {load_id} finalized successfully")

@op
def wait_for_l2_full_load(context: OpExecutionContext):
    """Wait for L1 to L2 data load completion flag."""
    poke_interval = 60
    max_pokes = 10  # Safety limit
    
    for i in range(max_pokes):
        context.log.info(f"Checking L1 to L2 load completion flag (attempt {i+1}/{max_pokes})")
        
        # Simulate SQL query checking for flag
        # In real implementation, this would query the database
        # sql_query = "select * from md.dwh_flag where flag_cd = 'l1_to_l2_load_successfull' and bussines_date = current_date - 1"
        
        # For simulation, assume flag becomes true after 3 checks
        if i >= 2:
            context.log.info("L1 to L2 load completion flag detected")
            return
        
        time.sleep(poke_interval)
    
    raise Failure("Timeout waiting for L1 to L2 load completion flag")

@op
def wait_for_success_end(context: OpExecutionContext):
    """Wait for previous successful execution completion."""
    poke_interval = 100
    max_pokes = 6  # 10 minutes max with safety margin
    
    external_workflow_id = "WF_MAIN_DATASETS_LOAD_L2_TO_L2"
    external_step_id = "end"
    
    for i in range(max_pokes):
        context.log.info(f"Checking previous execution of {external_workflow_id}.{external_step_id} (attempt {i+1}/{max_pokes})")
        
        # Simulate checking external workflow status
        # In real implementation, this would query workflow metadata
        # execution_delta = 1 day
        
        # For simulation, assume previous execution completed after 2 checks
        if i >= 1:
            context.log.info("Previous successful execution detected")
            return
        
        time.sleep(poke_interval)
    
    raise Failure(f"Timeout waiting for previous {external_workflow_id} execution")

@op
def run_sys_kill_all_session_pg(context: OpExecutionContext):
    """Trigger session cleanup workflow."""
    target_workflow_id = "sys_kill_all_session_pg"
    wait_for_completion = True
    
    context.log.info(f"Triggering external workflow: {target_workflow_id}")
    
    # Simulate triggering external workflow
    # In real implementation, this would call an API or use Dagster's job triggering
    context.log.info(f"Started workflow: {target_workflow_id}")
    
    if wait_for_completion:
        # Simulate waiting for completion
        time.sleep(2)
        context.log.info(f"Workflow {target_workflow_id} completed successfully")
    
    return target_workflow_id

@op(ins={"trigger_result": In(str)})
def run_wf_data_preparation_for_reports(context: OpExecutionContext, trigger_result: str):
    """Trigger data preparation for reports workflow."""
    target_workflow_id = "wf_data_preparation_for_reports"
    wait_for_completion = True
    pool = "dwh_l2"
    pool_slots = 1
    
    context.log.info(f"Triggering external workflow: {target_workflow_id} with pool={pool}, slots={pool_slots}")
    
    # Simulate triggering external workflow
    # In real implementation, this would call an API or use Dagster's job triggering
    context.log.info(f"Started workflow: {target_workflow_id}")
    
    if wait_for_completion:
        # Simulate waiting for completion
        time.sleep(3)
        context.log.info(f"Workflow {target_workflow_id} completed successfully")
    
    return target_workflow_id

@op(ins={"trigger_result": In(str)})
def load_ds_client_segmentation(context: OpExecutionContext, trigger_result: str):
    """Trigger client segmentation data load workflow."""
    target_workflow_id = "l1_to_l2_p_load_data_ds_client_segmentation_full"
    wait_for_completion = True
    
    context.log.info(f"Triggering external workflow: {target_workflow_id}")
    
    # Simulate triggering external workflow
    # In real implementation, this would call an API or use Dagster's job triggering
    context.log.info(f"Started workflow: {target_workflow_id}")
    
    if wait_for_completion:
        # Simulate waiting for completion
        time.sleep(2)
        context.log.info(f"Workflow {target_workflow_id} completed successfully")
    
    # Simulate loading data from view
    # table: wk_export.ds_client_segmentation_last_v
    segmentation_data = {"status": "loaded", "rows": 1000}
    return segmentation_data

@op(ins={"segmentation_data": In(dict)})
def send_flg_to_sap(context: OpExecutionContext, segmentation_data: Dict[str, Any]):
    """Send completion flag to SAP system after client segmentation loading completes."""
    # Inputs: table:wk_export.ds_client_segmentation_last_v
    context.log.info(f"Sending flag to SAP for segmentation data: {segmentation_data}")
    
    # Simulate HTTP request to SAP
    # sap_url = f"{context.resources.pipeline_resources['sap_base_url']}/flag"
    # headers = {"Authorization": f"Bearer {context.resources.pipeline_resources['sap_api_key']}"}
    # payload = {"segmentation_status": "complete", "data_summary": segmentation_data}
    
    # In real implementation:
    # response = requests.post(sap_url, json=payload, headers=headers)
    # response.raise_for_status()
    
    time.sleep(1)
    context.log.info("Flag sent to SAP successfully")
    
    return {"sap_response": "success", "timestamp": datetime.datetime.now().isoformat()}

@op
def email_on_failure(context: OpExecutionContext):
    """Send notification email on workflow failure."""
    recipients = "test@gmail.com"
    subject = "Airflow DAG Execution Failure"
    
    context.log.error(f"Sending failure email to {recipients}")
    
    # Simulate email sending
    # In real implementation, this would use smtplib or a notification service
    # smtp_server = context.resources.pipeline_resources['email_smtp_server']
    # smtp_port = context.resources.pipeline_resources['email_smtp_port']
    # sender = context.resources.pipeline_resources['email_sender']
    # password = context.resources.pipeline_resources['email_password']
    
    # message = f"Subject: {subject}\n\nWorkflow execution failed at {datetime.datetime.now()}"
    
    context.log.error(f"FAILURE NOTIFICATION: {subject}")
    context.log.error(f"Recipients: {recipients}")
    
    # This op would typically be triggered on failure via hook or sensor
    # For this example, we'll just log the notification

@job(
    resource_defs={"pipeline_resources": pipeline_resources},
    config={
        "ops": {
            "wait_for_l2_full_load": {"config": {"poke_interval": 60}},
            "wait_for_success_end": {"config": {"poke_interval": 100}},
        }
    }
)
def wf_main_datasets_load_l2_to_l2():
    """Main workflow for loading datasets from DWH L2 to L2 with segmentation processing and SAP integration."""
    
    # Start with waiting for L2 full load
    load_id = get_load_id(wait_for_l2_full_load())
    
    # Register workflow
    registration_done = workflow_registration(load_id)
    
    # Wait for previous success
    wait_done = wait_for_success_end(registration_done)
    
    # Run session cleanup
    cleanup_result = run_sys_kill_all_session_pg(wait_done)
    
    # Parallel branches after cleanup
    reports_result = run_wf_data_preparation_for_reports(cleanup_result)
    segmentation_data = load_ds_client_segmentation(cleanup_result)
    
    # Send flag to SAP after segmentation
    sap_result = send_flg_to_sap(segmentation_data)
    
    # Finalize workflow
    finalize = end(load_id)
    
    # End depends on both parallel branches
    finalize(reports_result, sap_result)
    
    # Failure notification (would be triggered via hook in real implementation)
    # For this example, we'll make it dependent on the end op
    email_on_failure(finalize)

if __name__ == "__main__":
    result = wf_main_datasets_load_l2_to_l2.execute_in_process()