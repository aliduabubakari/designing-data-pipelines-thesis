from dagster import job, op, OpExecutionContext
import time
import requests
import subprocess
from typing import Optional

@op
def wait_for_l2_full_load(context: OpExecutionContext) -> None:
    """Wait for L1 to L2 data load completion flag"""
    poke_interval = 60
    max_wait_time = 3600  # 1 hour max wait
    
    start_time = time.time()
    while time.time() - start_time < max_wait_time:
        # Simulate SQL query check
        # In real implementation, this would query the database
        context.log.info("Checking for L1 to L2 load completion flag...")
        time.sleep(poke_interval)
        
        # Mock successful condition after some time
        if time.time() - start_time > 120:  # Simulate success after 2 minutes
            context.log.info("L1 to L2 load completion flag detected")
            return
    
    raise Exception("Timeout waiting for L1 to L2 load completion")

@op
def get_load_id(context: OpExecutionContext) -> str:
    """Generate load identifier for the session"""
    load_id = f"load_{int(time.time())}"
    context.log.info(f"Generated load ID: {load_id}")
    return load_id

@op
def workflow_registration(context: OpExecutionContext, load_id: str) -> str:
    """Register workflow session in metadata system"""
    context.log.info(f"Registering workflow session with ID: {load_id}")
    # Simulate registration process
    return load_id

@op
def wait_for_success_end(context: OpExecutionContext, load_id: str) -> str:
    """Wait for previous successful execution completion"""
    poke_interval = 100
    max_wait_time = 3600  # 1 hour max wait
    
    start_time = time.time()
    while time.time() - start_time < max_wait_time:
        context.log.info("Checking for previous successful execution...")
        time.sleep(poke_interval)
        
        # Mock successful condition
        if time.time() - start_time > 180:  # Simulate success after 3 minutes
            context.log.info("Previous successful execution detected")
            return load_id
    
    raise Exception("Timeout waiting for previous successful execution")

@op
def run_sys_kill_all_session_pg(context: OpExecutionContext, load_id: str) -> str:
    """Trigger session cleanup workflow"""
    context.log.info(f"Triggering sys_kill_all_session_pg workflow for load ID: {load_id}")
    # Simulate external workflow trigger
    # In real implementation, this would use appropriate orchestration API
    time.sleep(1)  # Simulate workflow execution time
    context.log.info("Session cleanup workflow completed successfully")
    return load_id

@op
def run_wf_data_preparation_for_reports(context: OpExecutionContext, load_id: str) -> str:
    """Trigger data preparation for reports workflow"""
    context.log.info(f"Triggering wf_data_preparation_for_reports workflow for load ID: {load_id}")
    # Simulate external workflow trigger
    time.sleep(2)  # Simulate workflow execution time
    context.log.info("Data preparation workflow completed successfully")
    return load_id

@op
def load_ds_client_segmentation(context: OpExecutionContext, load_id: str) -> str:
    """Trigger client segmentation data load workflow"""
    context.log.info(f"Triggering client segmentation load workflow for load ID: {load_id}")
    # Simulate external workflow trigger
    time.sleep(3)  # Simulate workflow execution time
    context.log.info("Client segmentation load completed successfully")
    return load_id

@op
def send_flg_to_sap(context: OpExecutionContext, load_id: str) -> str:
    """Send completion flag to SAP system"""
    context.log.info(f"Sending completion flag to SAP for load ID: {load_id}")
    # Simulate HTTP request to SAP system
    # In real implementation, this would use requests library
    try:
        # Mock SAP API call
        context.log.info("Successfully sent flag to SAP system")
        return load_id
    except Exception as e:
        context.log.error(f"Failed to send flag to SAP: {e}")
        raise

@op
def end(context: OpExecutionContext, load_id: str) -> str:
    """Finalize workflow session with success status"""
    context.log.info(f"Finalizing workflow session {load_id} with success status")
    return load_id

@op
def email_on_failure(context: OpExecutionContext, load_id: Optional[str] = None) -> None:
    """Send notification email on workflow failure"""
    # This would typically be implemented as a sensor/hook in Dagster
    # For simplicity, we'll log the notification
    context.log.error(f"Workflow failure detected for load ID: {load_id}")
    context.log.error("Sending email to: test@gmail.com")
    context.log.error("Subject: Airflow DAG Execution Failure")

@job
def wf_main_datasets_load_l2_to_l2():
    """Main workflow for loading datasets from DWH L2 to L2"""
    load_id = get_load_id(wait_for_l2_full_load())
    registered_id = workflow_registration(load_id)
    waited_id = wait_for_success_end(registered_id)
    cleanup_id = run_sys_kill_all_session_pg(waited_id)
    
    # Parallel execution branches
    reports_id = run_wf_data_preparation_for_reports(cleanup_id)
    segmentation_id = load_ds_client_segmentation(cleanup_id)
    
    # Continue processing after segmentation
    sap_id = send_flg_to_sap(segmentation_id)
    final_id = end(sap_id)
    
    # The end step for reports branch
    end_reports = end(reports_id)
    
    # Failure notification would be handled by Dagster's built-in error handling
    # This op is included for completeness but wouldn't be called directly in the graph

if __name__ == "__main__":
    result = wf_main_datasets_load_l2_to_l2.execute_in_process()