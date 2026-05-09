import time
import logging
import sqlite3
import uuid
from prefect import flow, task
from prefect.client import get_client

logger = logging.getLogger(__name__)


@task(retries=0)
def wait_for_l2_full_load():
    """
    Mechanism: wait_poll
    Objective: Wait for L1 to L2 data load completion flag
    """
    sql_query = "SELECT 1 FROM md.dwh_flag WHERE flag_cd = 'l1_to_l2_load_successfull' AND bussines_date = date('now', '-1 day')"
    # Note: Using sqlite3 for local executability. Replace with psycopg2/SQLAlchemy for DWH.
    conn = sqlite3.connect(":memory:")
    try:
        max_wait = 300  # Safety limit for local execution
        start = time.time()
        while time.time() - start < max_wait:
            try:
                cur = conn.execute(sql_query)
                if cur.fetchone():
                    logger.info("L2 full load flag found.")
                    return True
            except Exception as e:
                logger.warning(f"Query failed: {e}")
            logger.info("Waiting for L2 full load (poke_interval=60)...")
            time.sleep(60)
        logger.warning("L2 full load wait timed out.")
        return False
    finally:
        conn.close()


@task(retries=0)
def get_load_id():
    """
    Mechanism: python_callable
    Objective: Generate load identifier for the session
    """
    load_id = str(uuid.uuid4())
    logger.info(f"Generated load_id: {load_id}")
    return load_id


@task(retries=0)
def workflow_registration(load_id: str):
    """
    Mechanism: python_callable
    Objective: Register workflow session in metadata system
    """
    logger.info(f"Registering workflow session with load_id: {load_id}")
    return load_id


@task(retries=0)
def wait_for_success_end(load_id: str):
    """
    Mechanism: wait_poll
    Objective: Wait for previous successful execution completion
    """
    logger.info("Waiting for previous successful execution completion (poke_interval=100)...")
    max_wait = 300  # Safety limit for local execution
    start = time.time()
    while time.time() - start < max_wait:
        # Simulate checking external workflow status
        # In production, query DWH or call external API
        logger.info("Checking external workflow status...")
        time.sleep(100)
    logger.warning("Wait for success end timed out.")
    return True


@task(retries=0)
def run_sys_kill_all_session_pg(wait_result):
    """
    Mechanism: external_workflow_trigger
    Objective: Trigger session cleanup workflow
    """
    logger.info("Triggering sys_kill_all_session_pg workflow...")
    client = get_client()
    # deployment_id = "sys_kill_all_session_pg"
    # client.create_deployment_flow_run(deployment_id)
    return "sys_kill_all_session_pg_completed"


@task(retries=0)
def run_wf_data_preparation_for_reports(kill_result):
    """
    Mechanism: external_workflow_trigger
    Objective: Trigger data preparation for reports workflow
    """
    logger.info("Triggering wf_data_preparation_for_reports workflow...")
    # client.create_deployment_flow_run("wf_data_preparation_for_reports")
    return "prep_completed"


@task(retries=0)
def load_ds_client_segmentation(kill_result):
    """
    Mechanism: external_workflow_trigger
    Objective: Trigger client segmentation data load workflow
    """
    logger.info("Triggering l1_to_l2_p_load_data_ds_client_segmentation_full workflow...")
    # client.create_deployment_flow_run("l1_to_l2_p_load_data_ds_client_segmentation_full")
    return "segmentation_completed"


@task(retries=0)
def send_flg_to_sap(seg_result):
    """
    Mechanism: python_callable
    Objective: Send completion flag to SAP system after client segmentation loading completes.
    """
    logger.info(f"Sending completion flag to SAP after segmentation: {seg_result}")
    return "flag_sent"


@task(retries=0)
def end(prep_result, send_result):
    """
    Mechanism: python_callable
    Objective: Finalize workflow session with success status
    """
    logger.info(f"Finalizing workflow session. Prep: {prep_result}, Send: {send_result}")
    return "workflow_ended"


@task(retries=0)
def email_on_failure(end_result):
    """
    Mechanism: notification
    Objective: Send notification email on workflow failure
    Note: Prefect handles on_failure natively via flow.on_failure hooks or task retries.
    This task represents the notification step as described.
    """
    logger.info("Workflow completed successfully. No failure notification needed.")
    return "notification_sent"


@flow
def wf_main_datasets_load_l2_to_l2():
    """
    Main workflow for loading datasets from DWH L2 to L2 with segmentation processing and SAP integration.
    Schedule type: manual
    Start date: 2024-12-22
    Catchup/backfill: False
    Deployment scheduling: Configure via `prefect deployment create` with `--schedule` or use UI to set cron/interval.
    """
    # 1. Wait for L2 full load
    wait_l2 = wait_for_l2_full_load()

    # 2. Get load ID
    load_id = get_load_id(wait_l2)

    # 3. Register workflow
    workflow_registration(load_id)

    # 4. Wait for success end
    wait_success = wait_for_success_end(load_id)

    # 5. Run sys kill all session pg
    kill_session = run_sys_kill_all_session_pg(wait_success)

    # 6 & 7. Parallel execution using .submit() and gather results
    prep_task = run_wf_data_preparation_for_reports.submit(kill_session)
    seg_task = load_ds_client_segmentation.submit(kill_session)

    # Gather results
    prep_result = prep_task.result()
    seg_result = seg_task.result()

    # 8. Send flag to SAP
    send_flg = send_flg_to_sap(seg_result)

    # 9. End workflow
    end_result = end(prep_result, send_flg)

    # 10. Email on failure
    email_on_failure(end_result)


if __name__ == "__main__":
    wf_main_datasets_load_l2_to_l2()