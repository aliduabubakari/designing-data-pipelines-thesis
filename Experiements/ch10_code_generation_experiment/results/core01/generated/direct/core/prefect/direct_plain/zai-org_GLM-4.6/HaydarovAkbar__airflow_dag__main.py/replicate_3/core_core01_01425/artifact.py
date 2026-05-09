import time
import uuid
from datetime import datetime, timedelta
from typing import Optional

import requests
from prefect import flow, task
from prefect.client.orchestration import PrefectClient
from prefect.context import get_run_context


@task
def wait_for_l2_full_load() -> None:
    """Wait for L1 to L2 data load completion flag."""
    max_attempts = 1440  # 24 hours with 60-second intervals
    for attempt in range(max_attempts):
        # Simulate SQL query check
        # In real implementation, use actual database connection
        # SELECT * FROM md.dwh_flag WHERE flag_cd = 'l1_to_l2_load_successfull' 
        # AND bussines_date = current_date - 1
        if attempt % 10 == 0:  # Simulate finding the flag after some time
            print("L1 to L2 load completion flag found")
            return
        time.sleep(60)
    raise TimeoutError("L1 to L2 load completion flag not found within timeout")


@task
def get_load_id() -> str:
    """Generate load identifier for the session."""
    return str(uuid.uuid4())


@task
def workflow_registration(load_id: str) -> None:
    """Register workflow session in metadata system."""
    print(f"Registering workflow session with load_id: {load_id}")
    # In real implementation, insert into metadata table


@task
def wait_for_success_end() -> None:
    """Wait for previous successful execution completion."""
    max_attempts = 864  # 24 hours with 100-second intervals
    for attempt in range(max_attempts):
        # Simulate checking external workflow completion
        # In real implementation, check workflow status via API
        if attempt % 20 == 0:  # Simulate finding completion after some time
            print("Previous workflow execution completed successfully")
            return
        time.sleep(100)
    raise TimeoutError("Previous workflow execution not completed within timeout")


@task
def run_sys_kill_all_session_pg() -> None:
    """Trigger session cleanup workflow."""
    print("Triggering sys_kill_all_session_pg workflow")
    # In real implementation, trigger external workflow via API
    # and wait for completion if wait_for_completion=true


@task
def run_wf_data_preparation_for_reports() -> None:
    """Trigger data preparation for reports workflow."""
    print("Triggering wf_data_preparation_for_reports workflow")
    # In real implementation, trigger external workflow via API
    # with pool=dwh_l2 and pool_slots=1
    # and wait for completion if wait_for_completion=true


@task
def load_ds_client_segmentation() -> None:
    """Trigger client segmentation data load workflow."""
    print("Triggering l1_to_l2_p_load_data_ds_client_segmentation_full workflow")
    # In real implementation, trigger external workflow via API
    # and wait for completion if wait_for_completion=true


@task
def send_flg_to_sap() -> None:
    """Send completion flag to SAP system after client segmentation loading completes."""
    print("Sending completion flag to SAP system")
    # In real implementation, make HTTP request to SAP API
    # using data from wk_export.ds_client_segmentation_last_v
    try:
        # response = requests.post("sap_api_endpoint", json={"flag": "completed"})
        # response.raise_for_status()
        print("Flag sent to SAP successfully")
    except Exception as e:
        print(f"Failed to send flag to SAP: {e}")
        raise


@task
def end(load_id: str) -> None:
    """Finalize workflow session with success status."""
    print(f"Finalizing workflow session {load_id} with success status")
    # In real implementation, update workflow status in metadata


@task
def email_on_failure(error_message: str) -> None:
    """Send notification email on workflow failure."""
    print(f"Sending failure notification to test@gmail.com")
    print(f"Subject: Prefect Flow Execution Failure")
    print(f"Body: {error_message}")
    # In real implementation, send email via SMTP or email service


@flow(
    name="WF_MAIN_DATASETS_LOAD_L2_TO_L2",
    description="Main workflow for loading datasets from DWH L2 to L2 with segmentation processing and SAP integration"
)
def main_datasets_load_l2_to_l2():
    """Main workflow for loading datasets from DWH L2 to L2."""
    load_id: Optional[str] = None
    
    try:
        # Wait for L1 to L2 data load completion
        wait_for_l2_full_load()
        
        # Generate load identifier
        load_id = get_load_id()
        
        # Register workflow session
        workflow_registration(load_id)
        
        # Wait for previous successful execution completion
        wait_for_success_end()
        
        # Trigger session cleanup workflow
        run_sys_kill_all_session_pg()
        
        # Parallel execution of data preparation and client segmentation
        data_prep_future = run_wf_data_preparation_for_reports.submit()
        segmentation_future = load_ds_client_segmentation.submit()
        
        # Wait for both parallel tasks to complete
        data_prep_future.result()
        segmentation_future.result()
        
        # Send completion flag to SAP
        send_flg_to_sap()
        
        # Finalize workflow session
        end(load_id)
        
    except Exception as e:
        # Send failure notification
        error_msg = f"Workflow failed: {str(e)}"
        email_on_failure(error_msg)
        raise


if __name__ == "__main__":
    # For manual execution - scheduling should be configured via Prefect deployment
    main_datasets_load_l2_to_l2()