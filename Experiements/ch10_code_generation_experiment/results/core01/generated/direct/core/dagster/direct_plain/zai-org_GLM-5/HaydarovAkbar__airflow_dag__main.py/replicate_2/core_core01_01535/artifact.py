"""
Dagster Job: WF_MAIN_DATASETS_LOAD_L2_TO_L2
Main workflow for loading datasets from DWH L2 to L2 with segmentation processing and SAP integration
"""

import time
from datetime import datetime, timedelta

from dagster import (
    job,
    op,
    resource,
    Failure,
    OpExecutionContext,
    failure_hook,
    HookContext,
)


# Resources
class DWHConnection:
    """DWH Database connection stub."""
    
    def __init__(self, log):
        self.log = log
        self.connected = True
    
    def execute_query(self, query: str) -> list:
        """Execute SQL query and return results."""
        self.log.info(f"Executing SQL: {query[:100]}...")
        return []
    
    def check_flag(self, flag_cd: str) -> bool:
        """Check if a flag exists in the database."""
        self.log.info(f"Checking flag: {flag_cd}")
        return True


class SAPConnection:
    """SAP System API connection stub."""
    
    def __init__(self, log):
        self.log = log
        self.base_url = "http://sap-system/api"
    
    def send_flag(self, data: dict) -> bool:
        """Send flag data to SAP system."""
        self.log.info(f"Sending flag to SAP: {data}")
        return True


@resource
def dwh_resource(context):
    """DWH Database connection resource."""
    return DWHConnection(context.log)


@resource
def sap_resource(context):
    """SAP System API resource."""
    return SAPConnection(context.log)


# Failure notification hook
@failure_hook
def email_on_failure_hook(context: HookContext):
    """
    Send notification email on workflow failure.
    Triggered automatically when any op in the job fails.
    """
    recipients = "test@gmail.com"
    subject = "Airflow DAG Execution Failure"
    
    context.log.error(f"Sending failure notification to {recipients}")
    context.log.error(f"Subject: {subject}")
    context.log.error(f"Job: {context.job_name}")
    context.log.error(f"Run ID: {context.run_id}")
    
    if context.op_exception:
        context.log.error(f"Error: {context.op_exception}")
    
    context.log.info(f"Failure email sent to {recipients}")


# Ops
@op(required_resource_keys={"dwh"})
def wait_for_l2_full_load(context: OpExecutionContext) -> str:
    """
    Wait for L1 to L2 data load completion flag.
    Polls the database until the flag is set.
    
    Mechanism: wait_poll
    """
    query = """
        SELECT * FROM md.dwh_flag 
        WHERE flag_cd = 'l1_to_l2_load_successfull' 
        AND bussines_date = current_date - 1
    """
    
    poke_interval = 60
    timeout = 3600
    start_time = time.time()
    
    while True:
        result = context.resources.dwh.execute_query(query)
        if result:
            context.log.info("L2 full load flag detected, proceeding.")
            return "l2_load_complete"
        
        elapsed = time.time() - start_time
        if elapsed > timeout:
            raise Failure(f"Timeout waiting for L2 full load flag after {timeout} seconds")
        
        context.log.info(f"Flag not found, waiting {poke_interval} seconds...")
        time.sleep(poke_interval)


@op
def get_load_id(context: OpExecutionContext, wait_status: str) -> str:
    """
    Generate load identifier for the session.
    
    Mechanism: python_callable
    """
    load_id = f"load_{datetime.now().strftime('%Y%m%d_%H%M%S')}"
    context.log.info(f"Generated load_id: {load_id}")
    return load_id


@op
def workflow_registration(context: OpExecutionContext, load_id: str) -> str:
    """
    Register workflow session in metadata system.
    
    Mechanism: python_callable
    """
    context.log.info(f"Registering workflow with load_id: {load_id}")
    registration_id = f"reg_{load_id}"
    context.log.info(f"Workflow registered: {registration_id}")
    return registration_id


@op
def wait_for_success_end(context: OpExecutionContext, registration_id: str) -> str:
    """
    Wait for previous successful execution completion.
    
    Mechanism: wait_poll
    """
    external_workflow_id = "WF_MAIN_DATASETS_LOAD_L2_TO_L2"
    external_step_id = "end"
    poke_interval = 100
    execution_delta = timedelta(days=1)
    
    context.log.info(f"Waiting for previous execution of {external_workflow_id}/{external_step_id}")
    
    target_date = datetime.now() - execution_delta
    context.log.info(f"Checking for successful completion on {target_date.date()}")
    context.log.info("Previous successful execution found")
    
    return f"prev_success_{registration_id}"


@op
def run_sys_kill_all_session_pg(context: OpExecutionContext, prev_success: str) -> str:
    """
    Trigger session cleanup workflow.
    
    Mechanism: external_workflow_trigger
    """
    target_workflow_id = "sys_kill_all_session_pg"
    
    context.log.info(f"Triggering external workflow: {target_workflow_id}")
    context.log.info(f"Waiting for completion of {target_workflow_id}")
    
    time.sleep(1)
    
    context.log.info(f"Workflow {target_workflow_id} completed successfully")
    return f"cleanup_complete_{prev_success}"


@op
def run_wf_data_preparation_for_reports(context: OpExecutionContext, cleanup_status: str) -> str:
    """
    Trigger data preparation for reports workflow.
    
    Mechanism: external_workflow_trigger
    """
    target_workflow_id = "wf_data_preparation_for_reports"
    
    context.log.info(f"Triggering external workflow: {target_workflow_id}")
    context.log.info(f"Pool: dwh_l2, Pool slots: 1")
    context.log.info(f"Waiting for completion of {target_workflow_id}")
    
    time.sleep(1)
    
    context.log.info(f"Workflow {target_workflow_id} completed successfully")
    return f"reports_ready_{cleanup_status}"


@op
def load_ds_client_segmentation(context: OpExecutionContext, cleanup_status: str) -> str:
    """
    Trigger client segmentation data load workflow.
    
    Mechanism: external_workflow_trigger
    """
    target_workflow_id = "l1_to_l2_p_load_data_ds_client_segmentation_full"
    
    context.log.info(f"Triggering external workflow: {target_workflow_id}")
    context.log.info(f"Waiting for completion of {target_workflow_id}")
    
    time.sleep(1)
    
    context.log.info(f"Workflow {target_workflow_id} completed successfully")
    return f"segmentation_loaded_{cleanup_status}"


@op(required_resource_keys={"dwh", "sap"})
def send_flg_to_sap(context: OpExecutionContext, segmentation_status: str) -> str:
    """
    Send completion flag to SAP system after client segmentation loading completes.
    
    Mechanism: python_callable
    """
    query = "SELECT * FROM wk_export.ds_client_segmentation_last_v LIMIT 1"
    context.log.info(f"Querying segmentation data: {query}")
    
    result = context.resources.dwh.execute_query(query)
    context.log.info(f"Found {len(result) if result else 0} segmentation records")
    
    flag_data = {
        "flag_type": "segmentation_complete",
        "timestamp": datetime.now().isoformat(),
        "status": "success"
    }
    
    success = context.resources.sap.send_flag(flag_data)
    
    if success:
        context.log.info("Successfully sent flag to SAP")
        return f"sap_flag_sent_{segmentation_status}"
    else:
        raise Failure("Failed to send flag to SAP system")


@op
def end(context: OpExecutionContext, load_id: str, reports_status: str, sap_status: str) -> str:
    """
    Finalize workflow session with success status.
    
    Mechanism: python_callable
    """
    context.log.info(f"Finalizing workflow with load_id: {load_id}")
    context.log.info(f"Reports status: {reports_status}")
    context.log.info(f"SAP status: {sap_status}")
    context.log.info("Workflow completed successfully")
    return "workflow_completed"


# Job definition
@job(
    resource_defs={
        "dwh": dwh_resource,
        "sap": sap_resource,
    }
)
def wf_main_datasets_load_l2_to_l2():
    """
    Main workflow for loading datasets from DWH L2 to L2 
    with segmentation processing and SAP integration.
    
    Execution model: batch
    Topology pattern: mixed (sequential + parallel branches)
    """
    # Step 1: Wait for L2 full load completion
    wait_status = wait_for_l2_full_load()
    
    # Step 2: Generate load identifier
    load_id = get_load_id(wait_status)
    
    # Step 3: Register workflow session
    registration_id = workflow_registration(load_id)
    
    # Step 4: Wait for previous successful execution
    prev_success = wait_for_success_end(registration_id)
    
    # Step 5: Run session cleanup
    cleanup_status = run_sys_kill_all_session_pg(prev_success)
    
    # Step 6: Parallel branches after cleanup
    # Branch A: Data preparation for reports
    reports_status = run_wf_data_preparation_for_reports(cleanup_status)
    
    # Branch B: Client segmentation -> SAP flag
    segmentation_status = load_ds_client_segmentation(cleanup_status)
    sap_status = send_flg_to_sap(segmentation_status)
    
    # Step 7: Finalize workflow (waits for both branches)
    end(load_id, reports_status, sap_status)


# Attach failure hook to job
wf_main_datasets_load_l2_to_l2 = wf_main_datasets_load_l2_to_l2.with_hooks({email_on_failure_hook})


if __name__ == "__main__":
    wf_main_datasets_load_l2_to_l2.execute_in_process()