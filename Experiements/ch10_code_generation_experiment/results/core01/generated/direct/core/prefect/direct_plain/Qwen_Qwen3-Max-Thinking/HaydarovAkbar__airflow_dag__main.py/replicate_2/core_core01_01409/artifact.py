from prefect import flow, task
from prefect.tasks import task_input_hash
import time
import requests
import logging

# Mock or placeholder implementations for callable steps
# In real usage, these would contain actual business logic

@task(retries=0)
def get_load_id():
    # Simulate generating a load ID
    import uuid
    load_id = str(uuid.uuid4())
    print(f"Generated load_id: {load_id}")
    return load_id

@task(retries=0)
def workflow_registration(load_id: str):
    print(f"Registering workflow with load_id: {load_id}")

@task(retries=0)
def end(load_id: str):
    print(f"Finalizing workflow with load_id: {load_id}")

@task
def wait_for_l2_full_load():
    # Simulate polling until condition is met
    # In real use, this would query the DWH
    print("Waiting for L1 to L2 load completion flag...")
    # Simulate success after one check
    time.sleep(1)

@task
def wait_for_success_end():
    # Simulate waiting for previous run's end task to succeed
    print("Waiting for previous execution's end task to complete...")
    time.sleep(1)

@task(retries=0)
def run_sys_kill_all_session_pg():
    # Trigger external workflow: sys_kill_all_session_pg
    print("Triggering sys_kill_all_session_pg workflow...")
    # In real use, this might call an API or Prefect flow run
    time.sleep(2)

@task(retries=0)
def run_wf_data_preparation_for_reports():
    # Trigger external workflow: wf_data_preparation_for_reports
    print("Triggering wf_data_preparation_for_reports workflow...")
    time.sleep(2)

@task(retries=0)
def load_ds_client_segmentation():
    # Trigger external workflow: l1_to_l2_p_load_data_ds_client_segmentation_full
    print("Triggering client segmentation load workflow...")
    time.sleep(2)

@task(retries=0)
def send_flg_to_sap():
    # Send flag to SAP after segmentation load
    # Input: table wk_export.ds_client_segmentation_last_v (assumed available)
    print("Sending completion flag to SAP system...")
    # Example HTTP request to SAP
    # requests.post("https://sap.example.com/flag", json={"flag": "completed"})
    time.sleep(1)

@task
def email_on_failure():
    # Send email on failure
    print("Sending failure notification email to test@gmail.com")
    logging.error("Workflow failed. Notification sent.")

# Main flow
@flow(name="WF_MAIN_DATASETS_LOAD_L2_TO_L2")
def main_flow():
    try:
        # Step 1: Wait for L2 full load
        wait_for_l2_full_load()

        # Step 2: Get load ID
        load_id = get_load_id()

        # Step 3: Register workflow
        workflow_registration(load_id)

        # Step 4: Wait for previous success end
        wait_for_success_end()

        # Step 5: Run session cleanup
        run_sys_kill_all_session_pg()

        # Step 6: Parallel branches
        # Branch A: Data prep for reports
        data_prep_future = run_wf_data_preparation_for_reports.submit()

        # Branch B: Client segmentation load
        seg_load_future = load_ds_client_segmentation.submit()
        # Wait for segmentation to finish before sending flag to SAP
        seg_load_future.result()
        send_flg_to_sap()

        # Wait for data prep to finish
        data_prep_future.result()

        # Step 7: End workflow
        end(load_id)

    except Exception as e:
        # On any failure, send email
        email_on_failure()
        raise e

# Scheduling note: This flow is manually triggered.
# For scheduled runs, deploy with:
#   prefect deployment build ... --cron "..."  (if needed)
# But per description: Schedule type = manual, so no cron.

if __name__ == "__main__":
    main_flow()