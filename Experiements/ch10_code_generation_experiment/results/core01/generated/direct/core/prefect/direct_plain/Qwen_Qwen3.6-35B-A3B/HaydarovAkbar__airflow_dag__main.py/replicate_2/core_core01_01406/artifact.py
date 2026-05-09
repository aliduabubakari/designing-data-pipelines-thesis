import time
import uuid
import logging
import requests
import smtplib
from email.mime.text import MIMEText
from prefect import flow, task

logger = logging.getLogger(__name__)


@task(retries=0)
def wait_for_l2_full_load():
    """Wait for L1 to L2 data load completion flag via SQL polling."""
    # Mechanism: wait_poll -> sql_query
    sql_query = "select * from md.dwh_flag where flag_cd = 'l1_to_l2_load_successfull' and bussines_date = current_date - 1"
    poke_interval = 60
    logger.info(f"Starting wait_poll loop. SQL: {sql_query}")
    # In production, replace with actual DB connection and query execution
    condition_met = False
    attempt = 0
    while not condition_met:
        attempt += 1
        logger.info(f"Polling attempt {attempt}...")
        # result = db.execute(sql_query).fetchone()
        # condition_met = bool(result)
        condition_met = True  # Simulated success for execution safety
        if not condition_met:
            time.sleep(poke_interval)
    logger.info("L2 full load flag detected.")
    return True


@task(retries=0)
def get_load_id():
    """Generate load identifier for the session."""
    # Mechanism: python_callable
    load_id = str(uuid.uuid4())
    logger.info(f"Generated load_id: {load_id}")
    return load_id


@task(retries=0)
def workflow_registration(load_id: str):
    """Register workflow session in metadata system."""
    # Mechanism: python_callable
    logger.info(f"Registering workflow session with load_id: {load_id}")
    # Placeholder for metadata registration logic
    return True


@task(retries=0)
def wait_for_success_end():
    """Wait for previous successful execution completion."""
    # Mechanism: wait_poll
    external_workflow_id = "WF_MAIN_DATASETS_LOAD_L2_TO_L2"
    external_step_id = "end"
    poke_interval = 100
    logger.info(f"Starting wait_poll loop for {external_workflow_id} step {external_step_id}")
    condition_met = False
    attempt = 0
    while not condition_met:
        attempt += 1
        logger.info(f"Polling attempt {attempt}...")
        # status = check_external_workflow_status(external_workflow_id, external_step_id)
        # condition_met = status == "COMPLETED"
        condition_met = True  # Simulated success for execution safety
        if not condition_met:
            time.sleep(poke_interval)
    logger.info("Previous execution completed.")
    return True


@task(retries=0)
def run_sys_kill_all_session_pg():
    """Trigger session cleanup workflow."""
    # Mechanism: external_workflow_trigger
    target_workflow_id = "sys_kill_all_session_pg"
    logger.info(f"Triggering external workflow: {target_workflow_id}")
    # Placeholder for triggering logic (e.g., API call or subprocess)
    # requests.post(f"http://prefect-api/workflows/{target_workflow_id}/trigger")
    return True


@task(retries=0)
def run_wf_data_preparation_for_reports():
    """Trigger data preparation for reports workflow."""
    # Mechanism: external_workflow_trigger
    target_workflow_id = "wf_data_preparation_for_reports"
    logger.info(f"Triggering external workflow: {target_workflow_id}")
    # Placeholder for triggering logic
    return True


@task(retries=0)
def load_ds_client_segmentation():
    """Trigger client segmentation data load workflow."""
    # Mechanism: external_workflow_trigger
    target_workflow_id = "l1_to_l2_p_load_data_ds_client_segmentation_full"
    logger.info(f"Triggering external workflow: {target_workflow_id}")
    # Placeholder for triggering logic
    return True


@task(retries=0)
def send_flg_to_sap(segmentation_result):
    """Send completion flag to SAP system."""
    # Mechanism: python_callable
    # Inputs: table:wk_export.ds_client_segmentation_last_v
    logger.info("Sending completion flag to SAP system...")
    # Placeholder for HTTP request to SAP
    # requests.post("http://sap_conn/api/flag", json={"table": "wk_export.ds_client_segmentation_last_v", "status": "success"})
    return True


@task(retries=0)
def end(load_id: str):
    """Finalize workflow session with success status."""
    # Mechanism: python_callable
    logger.info(f"Finalizing workflow session with load_id: {load_id}")
    return True


@task(retries=0)
def email_on_failure():
    """Send notification email on workflow failure."""
    # Mechanism: notification
    recipients = ["test@gmail.com"]
    subject = "Airflow DAG Execution Failure"
    body = "The workflow WF_MAIN_DATASETS_LOAD_L2_TO_L2 has failed."
    logger.info(f"Sending email notification to {recipients}: {subject}")
    # Placeholder for actual email sending logic
    # msg = MIMEText(body)
    # msg['Subject'] = subject
    # msg['From'] = "noreply@example.com"
    # msg['To'] = ", ".join(recipients)
    # with smtplib.SMTP("smtp.example.com", 587) as server:
    #     server.send_message(msg)
    return True


@flow
def wf_main_datasets_load_l2_to_l2():
    """
    Main workflow for loading datasets from DWH L2 to L2 with segmentation processing and SAP integration.
    Schedule type: manual
    Start date: 2024-12-22
    Catchup/backfill: False
    Note: For production deployment scheduling, configure the Prefect deployment with a cron expression
    or interval, and set `is_schedule_enabled=False` for manual triggers.
    """
    # 1. Wait for L2 full load
    wait_for_l2_full_load()

    # 2. Get load ID
    load_id = get_load_id()

    # 3. Register workflow
    workflow_registration(load_id)

    # 4. Wait for previous success end
    wait_for_success_end()

    # 5. Run session cleanup
    run_sys_kill_all_session_pg()

    # 6. Parallel execution using .submit() and gather results
    prep_future = run_wf_data_preparation_for_reports.submit()
    seg_future = load_ds_client_segmentation.submit()

    # Gather results to ensure completion before downstream tasks
    prep_future.result()
    seg_result = seg_future.result()

    # 7. Send flag to SAP (depends on segmentation)
    send_flg_to_sap(seg_result)

    # 8. End workflow
    end(load_id)

    # 9. Email on failure (triggered after end per graph; in production, use flow.on_failure handler)
    email_on_failure()


if __name__ == "__main__":
    wf_main_datasets_load_l2_to_l2()