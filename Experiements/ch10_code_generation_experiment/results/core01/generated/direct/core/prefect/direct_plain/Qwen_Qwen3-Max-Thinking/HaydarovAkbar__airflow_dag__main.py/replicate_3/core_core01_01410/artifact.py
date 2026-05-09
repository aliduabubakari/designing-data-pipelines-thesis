from prefect import flow, task
import time
import requests
import subprocess
from typing import Any, Dict, Optional


@task(retries=0)
def get_load_id() -> str:
    # Simulate generating a load ID (e.g., timestamp or UUID)
    import uuid
    return str(uuid.uuid4())


@task(retries=0)
def workflow_registration(load_id: str) -> None:
    # Simulate registering workflow in metadata system
    print(f"Registered workflow with load_id: {load_id}")


@task(retries=0)
def end(load_id: str) -> None:
    # Simulate finalizing workflow session
    print(f"Finalized workflow with load_id: {load_id}")


@task
def wait_for_l2_full_load() -> None:
    # Poll until flag exists in dwh_flag table
    # In real use, this would connect to DWH and run the query
    # Here we simulate with a fixed wait for demo
    print("Waiting for L1 to L2 load completion flag...")
    time.sleep(60)  # simulate poke_interval=60


@task
def wait_for_success_end() -> None:
    # Wait for previous run's 'end' step to succeed (1 day ago)
    # Simulated with sleep
    print("Waiting for previous successful execution to complete...")
    time.sleep(100)  # simulate poke_interval=100


@task(retries=0)
def run_sys_kill_all_session_pg() -> None:
    # Trigger external workflow: sys_kill_all_session_pg
    # In real use, this might call an API or CLI to trigger another workflow
    print("Triggering sys_kill_all_session_pg workflow...")
    # Simulate waiting for completion
    time.sleep(30)


@task(retries=0)
def run_wf_data_preparation_for_reports() -> None:
    # Trigger external workflow: wf_data_preparation_for_reports
    print("Triggering wf_data_preparation_for_reports workflow...")
    # Simulate waiting for completion
    time.sleep(45)


@task(retries=0)
def load_ds_client_segmentation() -> None:
    # Trigger external workflow: l1_to_l2_p_load_data_ds_client_segmentation_full
    print("Triggering client segmentation load workflow...")
    # Simulate waiting for completion
    time.sleep(60)


@task(retries=0)
def send_flg_to_sap() -> None:
    # Send flag to SAP via HTTP
    # Assuming SAP endpoint and auth are configured
    try:
        response = requests.post(
            "https://sap-system.example.com/api/flag",
            json={"flag": "ds_client_segmentation_loaded"},
            timeout=30
        )
        response.raise_for_status()
        print("Flag sent to SAP successfully.")
    except Exception as e:
        print(f"Failed to send flag to SAP: {e}")
        raise


@task
def email_on_failure() -> None:
    # Send email on failure
    # In practice, use smtplib or email service
    print("Sending failure notification email to test@gmail.com")
    # Simulate email send
    pass


@flow
def WF_MAIN_DATASETS_LOAD_L2_TO_L2():
    try:
        # Initial wait
        wait_for_l2_full_load()

        # Get load ID and register
        load_id = get_load_id()
        workflow_registration(load_id)

        # Wait for previous success
        wait_for_success_end()

        # Run cleanup workflow
        run_sys_kill_all_session_pg()

        # Parallel branches
        prep_future = run_wf_data_preparation_for_reports.submit()
        seg_future = load_ds_client_segmentation.submit()

        # After segmentation completes, send flag to SAP
        seg_future.result()  # ensure segmentation is done
        send_flg_to_sap()

        # Wait for report prep to finish
        prep_future.result()

        # Finalize
        end(load_id)

    except Exception:
        email_on_failure()
        raise


# Scheduling note: This flow is manually triggered.
# For scheduled runs, deploy with a CronSchedule or IntervalSchedule via Prefect deployment.
if __name__ == "__main__":
    WF_MAIN_DATASETS_LOAD_L2_TO_L2()