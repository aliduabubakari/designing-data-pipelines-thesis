from prefect import flow, task
from prefect.tasks import task_input_hash
from typing import Any, Dict, Optional
import time
import requests
import logging

# Mock or placeholder implementations for mechanisms
# In real usage, these would connect to actual systems

@task(retries=0)
def get_load_id() -> str:
    # Simulate generating a load ID (e.g., timestamp or UUID)
    import uuid
    return str(uuid.uuid4())

@task(retries=0)
def workflow_registration(load_id: str) -> None:
    # Register workflow in metadata system
    logging.info(f"Registered workflow with load_id: {load_id}")

@task(retries=0)
def end(load_id: str) -> None:
    # Finalize workflow session
    logging.info(f"Workflow finalized successfully with load_id: {load_id}")

@task
def wait_for_l2_full_load() -> None:
    # Poll until flag is set in DWH
    # Simulated: in real case, query DWH
    logging.info("Waiting for L1 to L2 full load completion...")
    # Simulate waiting
    time.sleep(60)

@task
def wait_for_success_end() -> None:
    # Wait for previous run's 'end' step to succeed (1 day ago)
    # Simulated: in real case, check external workflow state
    logging.info("Waiting for previous successful execution to complete...")
    time.sleep(100)

@task(retries=0)
def run_sys_kill_all_session_pg() -> None:
    # Trigger external workflow: sys_kill_all_session_pg
    # Simulated as immediate success
    logging.info("Triggered sys_kill_all_session_pg workflow")

@task(retries=0)
def run_wf_data_preparation_for_reports() -> None:
    # Trigger external workflow: wf_data_preparation_for_reports
    logging.info("Triggered wf_data_preparation_for_reports workflow")

@task(retries=0)
def load_ds_client_segmentation() -> None:
    # Trigger external workflow: l1_to_l2_p_load_data_ds_client_segmentation_full
    logging.info("Triggered client segmentation load workflow")

@task(retries=0)
def send_flg_to_sap() -> None:
    # Send flag to SAP after segmentation load
    # Simulate HTTP request to SAP
    try:
        # Placeholder URL and data
        response = requests.post(
            "https://sap.example.com/api/flag",
            json={"flag": "segmentation_complete"},
            timeout=30
        )
        response.raise_for_status()
        logging.info("Flag sent to SAP successfully")
    except Exception as e:
        logging.error(f"Failed to send flag to SAP: {e}")
        raise

@task
def email_on_failure() -> None:
    # Send email on failure
    # In real usage, integrate with email service
    logging.error("Workflow failed. Sending notification to test@gmail.com")

# Main flow
@flow(name="WF_MAIN_DATASETS_LOAD_L2_TO_L2")
def main_flow():
    try:
        # Sequential steps
        wait_for_l2_full_load()
        load_id = get_load_id()
        workflow_registration(load_id)
        wait_for_success_end()
        run_sys_kill_all_session_pg()

        # Parallel branches
        prep_future = run_wf_data_preparation_for_reports.submit()
        seg_future = load_ds_client_segmentation.submit()
        seg_future.result()  # Wait for segmentation to finish before sending to SAP
        send_flg_to_sap()

        # Wait for both branches to complete
        prep_future.result()

        # Finalize
        end(load_id)
    except Exception as e:
        email_on_failure()
        raise

if __name__ == "__main__":
    # For local execution
    main_flow()

# Note: For scheduling in Prefect, use a deployment with a CronSchedule or IntervalSchedule.
# Example deployment command:
# prefect deployment build main_flow.py:main_flow -n l2_to_l2_deployment --schedule "0 2 * * *"