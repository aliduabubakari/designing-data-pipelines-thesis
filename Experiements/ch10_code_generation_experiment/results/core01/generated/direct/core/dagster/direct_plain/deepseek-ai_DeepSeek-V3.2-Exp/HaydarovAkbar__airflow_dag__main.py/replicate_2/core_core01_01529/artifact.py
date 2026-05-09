import time
from datetime import datetime, timedelta
from typing import Any, Dict

import requests
from dagster import (
    DagsterInstance,
    Failure,
    In,
    Nothing,
    OpExecutionContext,
    Out,
    RetryPolicy,
    job,
    op,
    resource,
)
from dagster._core.storage.dagster_run import DagsterRunStatus


# Resources
@resource
def dwh_resource():
    """DWH database resource stub."""
    return {"connection_string": "postgresql://user:pass@dwh:5432/dwh"}


@resource
def sap_conn_resource():
    """SAP connection resource stub."""
    return {"base_url": "https://sap.example.com/api", "api_key": "dummy_key"}


@resource
def email_resource():
    """Email notification resource stub."""
    return {"smtp_server": "smtp.gmail.com", "port": 587, "sender": "noreply@example.com"}


# Helper functions
def execute_sql_query(context: OpExecutionContext, query: str) -> Any:
    """Execute SQL query against DWH."""
    # In a real implementation, use psycopg2 or similar
    context.log.info(f"Executing SQL: {query}")
    # Stub: return dummy result
    return [{"flag_cd": "l1_to_l2_load_successfull", "bussines_date": datetime.now().date()}]


def trigger_external_workflow(context: OpExecutionContext, workflow_id: str, params: Dict) -> str:
    """Trigger external workflow and return run ID."""
    context.log.info(f"Triggering external workflow: {workflow_id} with params: {params}")
    # Stub: simulate triggering
    return f"ext_run_{workflow_id}_{int(time.time())}"


def poll_workflow_completion(context: OpExecutionContext, run_id: str) -> bool:
    """Poll external workflow for completion."""
    context.log.info(f"Polling workflow run: {run_id}")
    # Stub: simulate completion after some polls
    return True


def send_http_request(context: OpExecutionContext, url: str, method: str = "POST", data: Dict = None) -> Dict:
    """Send HTTP request to SAP."""
    context.log.info(f"Sending {method} request to {url}")
    # Stub: simulate request
    return {"status": "success", "message": "Flag sent to SAP"}


def send_email_notification(context: OpExecutionContext, recipients: str, subject: str, body: str) -> None:
    """Send email notification."""
    context.log.info(f"Sending email to {recipients}: {subject}")
    # Stub: log instead of actual email
    context.log.info(f"Email body: {body}")


# Operations
@op(out={"load_id": Out(str)})
def get_load_id(context: OpExecutionContext) -> str:
    """Generate load identifier for the session."""
    load_id = f"load_{int(time.time())}"
    context.log.info(f"Generated load_id: {load_id}")
    return load_id


@op(ins={"load_id": In(str)})
def workflow_registration(context: OpExecutionContext, load_id: str) -> None:
    """Register workflow session in metadata system."""
    context.log.info(f"Registering workflow session with load_id: {load_id}")
    # Stub: implement registration logic
    pass


@op(ins={"load_id": In(str)})
def end(context: OpExecutionContext, load_id: str) -> None:
    """Finalize workflow session with success status."""
    context.log.info(f"Finalizing workflow session {load_id} with success status")
    # Stub: update metadata
    pass


@op
def wait_for_l2_full_load(context: OpExecutionContext) -> None:
    """Wait for L1 to L2 data load completion flag."""
    poke_interval = 60
    max_pokes = 10  # safety limit
    query = """
    select * from md.dwh_flag 
    where flag_cd = 'l1_to_l2_load_successfull' 
    and bussines_date = current_date - 1
    """
    
    for i in range(max_pokes):
        context.log.info(f"Polling for L2 full load completion (attempt {i+1}/{max_pokes})")
        result = execute_sql_query(context, query)
        
        if result:
            context.log.info("L2 full load flag found. Proceeding.")
            return
            
        context.log.info(f"Flag not found yet. Waiting {poke_interval} seconds.")
        time.sleep(poke_interval)
    
    raise Failure("Timeout waiting for L2 full load completion flag")


@op
def wait_for_success_end(context: OpExecutionContext) -> None:
    """Wait for previous successful execution completion."""
    poke_interval = 100
    max_pokes = 20  # safety limit
    external_workflow_id = "WF_MAIN_DATASETS_LOAD_L2_TO_L2"
    external_step_id = "end"
    execution_delta = timedelta(days=1)
    
    # Calculate target execution time
    target_time = datetime.now() - execution_delta
    
    for i in range(max_pokes):
        context.log.info(
            f"Polling for previous successful execution (attempt {i+1}/{max_pokes}) "
            f"for workflow {external_workflow_id}, step {external_step_id}"
        )
        
        # Stub: check if previous execution completed
        # In real implementation, query execution history
        if i > 2:  # Simulate finding after 3 attempts
            context.log.info("Previous successful execution found. Proceeding.")
            return
            
        context.log.info(f"Previous execution not found yet. Waiting {poke_interval} seconds.")
        time.sleep(poke_interval)
    
    raise Failure("Timeout waiting for previous successful execution")


@op
def run_sys_kill_all_session_pg(context: OpExecutionContext) -> None:
    """Trigger session cleanup workflow."""
    target_workflow_id = "sys_kill_all_session_pg"
    wait_for_completion = True
    
    run_id = trigger_external_workflow(
        context,
        target_workflow_id,
        {"trigger_time": datetime.now().isoformat()}
    )
    
    if wait_for_completion:
        context.log.info(f"Waiting for workflow {target_workflow_id} to complete")
        success = poll_workflow_completion(context, run_id)
        if not success:
            raise Failure(f"Workflow {target_workflow_id} failed or timed out")
    
    context.log.info(f"Workflow {target_workflow_id} completed successfully")


@op
def run_wf_data_preparation_for_reports(context: OpExecutionContext) -> None:
    """Trigger data preparation for reports workflow."""
    target_workflow_id = "wf_data_preparation_for_reports"
    wait_for_completion = True
    pool = "dwh_l2"
    pool_slots = 1
    
    run_id = trigger_external_workflow(
        context,
        target_workflow_id,
        {
            "trigger_time": datetime.now().isoformat(),
            "pool": pool,
            "pool_slots": pool_slots
        }
    )
    
    if wait_for_completion:
        context.log.info(f"Waiting for workflow {target_workflow_id} to complete")
        success = poll_workflow_completion(context, run_id)
        if not success:
            raise Failure(f"Workflow {target_workflow_id} failed or timed out")
    
    context.log.info(f"Workflow {target_workflow_id} completed successfully")


@op
def load_ds_client_segmentation(context: OpExecutionContext) -> None:
    """Trigger client segmentation data load workflow."""
    target_workflow_id = "l1_to_l2_p_load_data_ds_client_segmentation_full"
    wait_for_completion = True
    
    run_id = trigger_external_workflow(
        context,
        target_workflow_id,
        {"trigger_time": datetime.now().isoformat()}
    )
    
    if wait_for_completion:
        context.log.info(f"Waiting for workflow {target_workflow_id} to complete")
        success = poll_workflow_completion(context, run_id)
        if not success:
            raise Failure(f"Workflow {target_workflow_id} failed or timed out")
    
    context.log.info(f"Workflow {target_workflow_id} completed successfully")


@op(ins={"segmentation_data": In(None)})
def send_flg_to_sap(context: OpExecutionContext, segmentation_data: None) -> None:
    """Send completion flag to SAP system after client segmentation loading completes."""
    # segmentation_data would come from wk_export.ds_client_segmentation_last_v
    sap_config = context.resources.sap_conn
    url = f"{sap_config['base_url']}/flags"
    
    # Prepare flag data
    flag_data = {
        "flag_type": "client_segmentation_complete",
        "timestamp": datetime.now().isoformat(),
        "source": "DWH_L2"
    }
    
    response = send_http_request(
        context,
        url,
        method="POST",
        data=flag_data
    )
    
    if response.get("status") != "success":
        raise Failure(f"Failed to send flag to SAP: {response.get('message', 'Unknown error')}")
    
    context.log.info("Successfully sent completion flag to SAP")


@op
def email_on_failure(context: OpExecutionContext) -> None:
    """Send notification email on workflow failure."""
    # This would typically be triggered by Dagster's failure hooks
    # For simplicity, we implement as a regular op that checks if previous ops failed
    recipients = "test@gmail.com"
    subject = "Airflow DAG Execution Failure"
    
    # Get the run status from context
    run_id = context.run_id
    instance = DagsterInstance.get()
    run = instance.get_run_by_id(run_id)
    
    if run and run.status == DagsterRunStatus.FAILURE:
        body = f"""
        Workflow execution failed.
        
        Run ID: {run_id}
        Pipeline: WF_MAIN_DATASETS_LOAD_L2_TO_L2
        Failure time: {datetime.now().isoformat()}
        
        Please check the logs for details.
        """
        
        send_email_notification(context, recipients, subject, body)
        context.log.info("Failure notification email sent")
    else:
        context.log.info("Workflow succeeded, no failure email needed")


# Define the job with dependencies
@job(
    resource_defs={
        "dwh": dwh_resource,
        "sap_conn": sap_conn_resource,
        "email": email_resource,
    }
)
def wf_main_datasets_load_l2_to_l2():
    """Main workflow for loading datasets from DWH L2 to L2 with segmentation processing and SAP integration."""
    
    # Start with waiting for L2 full load
    load_id = get_load_id()
    
    # Set up dependencies
    workflow_registration(load_id)
    final_end = end(load_id)
    
    # Parallel branches after cleanup
    data_prep = run_wf_data_preparation_for_reports()
    segmentation = load_ds_client_segmentation()
    
    # SAP integration after segmentation
    sap_flag = send_flg_to_sap(segmentation)
    
    # Failure notification (runs after everything)
    email_on_failure()


if __name__ == "__main__":
    # Local execution
    result = wf_main_datasets_load_l2_to_l2.execute_in_process()
    print(f"Execution completed with status: {result.success}")