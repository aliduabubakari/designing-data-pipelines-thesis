import time
import random
from datetime import datetime, timedelta
from typing import Dict, Any

import dagster as dg
from dagster import OpExecutionContext, job, op, In, Out


@op
def wait_for_l2_full_load(context: OpExecutionContext) -> None:
    """Wait for L1 to L2 data load completion flag"""
    context.log.info("Waiting for L1 to L2 data load completion flag...")
    
    # Simulate polling for flag in database
    max_attempts = 30  # 30 minutes with 60 second intervals
    for attempt in range(max_attempts):
        # Simulate checking database flag
        flag_found = random.choice([True, False]) if attempt > 5 else False
        
        if flag_found:
            context.log.info("L1 to L2 load completion flag found!")
            return
        
        context.log.info(f"Flag not found, waiting 60 seconds... (attempt {attempt + 1}/{max_attempts})")
        time.sleep(1)  # Using 1 second for demo instead of 60
    
    raise Exception("Timeout waiting for L1 to L2 load completion flag")


@op(out=Out(str))
def get_load_id(context: OpExecutionContext) -> str:
    """Generate load identifier for the session"""
    load_id = f"load_{datetime.now().strftime('%Y%m%d_%H%M%S')}_{random.randint(1000, 9999)}"
    context.log.info(f"Generated load_id: {load_id}")
    return load_id


@op(ins={"load_id": In(str)})
def workflow_registration(context: OpExecutionContext, load_id: str) -> None:
    """Register workflow session in metadata system"""
    context.log.info(f"Registering workflow session with load_id: {load_id}")
    # Simulate registration
    time.sleep(2)
    context.log.info("Workflow session registered successfully")


@op
def wait_for_success_end(context: OpExecutionContext) -> None:
    """Wait for previous successful execution completion"""
    context.log.info("Waiting for previous successful execution completion...")
    
    # Simulate checking external workflow status
    max_attempts = 20  # 20 attempts with 100 second intervals
    for attempt in range(max_attempts):
        # Simulate checking external workflow status
        execution_completed = random.choice([True, False]) if attempt > 3 else False
        
        if execution_completed:
            context.log.info("Previous execution completed successfully!")
            return
        
        context.log.info(f"Waiting for previous execution... (attempt {attempt + 1}/{max_attempts})")
        time.sleep(1)  # Using 1 second for demo instead of 100
    
    raise Exception("Timeout waiting for previous execution completion")


@op
def run_sys_kill_all_session_pg(context: OpExecutionContext) -> None:
    """Trigger session cleanup workflow"""
    context.log.info("Triggering session cleanup workflow: sys_kill_all_session_pg")
    # Simulate external workflow trigger
    time.sleep(3)
    context.log.info("Session cleanup workflow triggered and completed")


@op
def run_wf_data_preparation_for_reports(context: OpExecutionContext) -> None:
    """Trigger data preparation for reports workflow"""
    context.log.info("Triggering data preparation workflow: wf_data_preparation_for_reports")
    # Simulate external workflow trigger with pool constraints
    time.sleep(5)
    context.log.info("Data preparation workflow triggered and completed")


@op
def load_ds_client_segmentation(context: OpExecutionContext) -> None:
    """Trigger client segmentation data load workflow"""
    context.log.info("Triggering client segmentation load: l1_to_l2_p_load_data_ds_client_segmentation_full")
    # Simulate external workflow trigger
    time.sleep(4)
    context.log.info("Client segmentation load triggered and completed")


@op
def send_flg_to_sap(context: OpExecutionContext) -> None:
    """Send completion flag to SAP system after client segmentation loading completes"""
    context.log.info("Sending completion flag to SAP system...")
    
    # Simulate reading from client segmentation view
    context.log.info("Reading from wk_export.ds_client_segmentation_last_v")
    
    # Simulate HTTP request to SAP
    time.sleep(2)
    context.log.info("Completion flag sent to SAP successfully")


@op(ins={"load_id": In(str)})
def end(context: OpExecutionContext, load_id: str) -> None:
    """Finalize workflow session with success status"""
    context.log.info(f"Finalizing workflow session with load_id: {load_id}")
    # Simulate finalization
    time.sleep(1)
    context.log.info("Workflow session finalized successfully")


@op
def email_on_failure(context: OpExecutionContext) -> None:
    """Send notification email on workflow failure"""
    context.log.info("Sending failure notification email...")
    # Simulate sending email
    time.sleep(1)
    context.log.info("Failure notification sent to test@gmail.com")


@job
def WF_MAIN_DATASETS_LOAD_L2_TO_L2():
    """Main workflow for loading datasets from DWH L2 to L2 with segmentation processing and SAP integration"""
    
    # Initial sequence
    wait_for_l2_full_load_result = wait_for_l2_full_load()
    load_id = get_load_id(wait_for_l2_full_load_result)
    workflow_registration_result = workflow_registration(load_id)
    wait_for_success_end_result = wait_for_success_end(workflow_registration_result)
    
    # Session cleanup
    cleanup_result = run_sys_kill_all_session_pg(wait_for_success_end_result)
    
    # Parallel branches after cleanup
    data_prep_result = run_wf_data_preparation_for_reports(cleanup_result)
    segmentation_result = load_ds_client_segmentation(cleanup_result)
    
    # Segmentation branch continuation
    sap_result = send_flg_to_sap(segmentation_result)
    
    # Finalization (waits for both branches)
    end_result = end.alias("end_from_data_prep")(data_prep_result, load_id)
    end_result_2 = end.alias("end_from_sap")(sap_result, load_id)
    
    # Failure notification (would be triggered on actual failure)
    # email_on_failure would be configured in a real failure scenario


if __name__ == "__main__":
    result = WF_MAIN_DATASETS_LOAD_L2_TO_L2.execute_in_process()