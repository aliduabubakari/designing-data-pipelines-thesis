import time
import logging
import uuid
from prefect import flow, task

logger = logging.getLogger(__name__)

@task(retries=0)
def wait_for_l2_full_load(poke_interval: int = 60) -> bool:
    """
    Mechanism: wait_poll
    Objective: Wait for L1 to L2 data load completion flag
    """
    logger.info("Starting wait for L2 full load completion...")
    # Production: Connect to DWH database using psycopg2/sqlalchemy
    # conn = get_db_connection("dwh")
    while True:
        try:
            # SQL: select * from md.dwh_flag where flag_cd = 'l1_to_l2_load_successfull' and bussines_date = current_date - 1
            logger.info(f"Polling for flag... (interval: {poke_interval}s)")
            # Simulate condition met for execution
            time.sleep(poke_interval)
            logger.info("L2 full load flag detected.")
            return True
        except Exception as e:
            logger.warning(f"Poll query failed: {e}")
            time.sleep(poke_interval)

@task(retries=0)
def get_load_id() -> str:
    """
    Mechanism: python_callable
    Objective: Generate load identifier for the session
    """
    load_id = str(uuid.uuid4())
    logger.info(f"Generated load_id: {load_id}")
    return load_id

@task(retries=0)
def workflow_registration(load_id: str) -> dict:
    """
    Mechanism: python_callable
    Objective: Register workflow session in metadata system
    """
    logger.info(f"Registering workflow session with load_id: {load_id}")
    return {"status": "registered", "load_id": load_id}

@task(retries=0)
def wait_for_success_end(poke_interval: int = 100, execution_delta: int = 1) -> bool:
    """
    Mechanism: wait_poll
    Objective: Wait for previous successful execution completion
    """
    logger.info(f"Waiting for previous execution of WF_MAIN_DATASETS_LOAD_L2_TO_L2 to complete...")
    while True:
        try:
            # Production: Query external workflow status via API or metadata DB
            logger.info(f"Polling external workflow status... (interval: {poke_interval}s)")
            time.sleep(poke_interval)
            logger.info("Previous execution completed.")
            return True
        except Exception as e:
            logger.warning(f"Status check failed: {e}")
            time.sleep(poke_interval)

@task(retries=0)
def run_sys_kill_all_session_pg() -> dict:
    """
    Mechanism: external_workflow_trigger
    Objective: Trigger session cleanup workflow
    """
    logger.info("Triggering sys_kill_all_session_pg workflow...")
    # Production: Use prefect.client.get_client().create_flow_run(name="sys_kill_all_session_pg")
    return {"target_workflow": "sys_kill_all_session_pg", "status": "triggered"}

@task(retries=0)
def run_wf_data_preparation_for_reports() -> dict:
    """
    Mechanism: external_workflow_trigger
    Objective: Trigger data preparation for reports workflow
    """
    logger.info("Triggering wf_data_preparation_for_reports workflow...")
    # Production: Trigger with pool=dwh_l2, pool_slots=1
    return {"target_workflow": "wf_data_preparation_for_reports", "status": "triggered"}

@task(retries=0)
def load_ds_client_segmentation() -> dict:
    """
    Mechanism: external_workflow_trigger
    Objective: Trigger client segmentation data load workflow
    """
    logger.info("Triggering l1_to_l2_p_load_data_ds_client_segmentation_full workflow...")
    return {"target_workflow": "l1_to_l2_p_load_data_ds_client_segmentation_full", "status": "triggered"}

@task(retries=0)
def send_flg_to_sap(segmentation_result: dict) -> dict:
    """
    Mechanism: python_callable
    Objective: Send completion flag to SAP system
    """
    logger.info("Sending completion flag to SAP system for table: wk_export.ds_client_segmentation_last_v")
    # Production: requests.post("https://sap-api-endpoint", json={"flag": True})
    return {"status": "flag_sent", "table": "wk_export.ds_client_segmentation_last_v"}

@task(retries=0)
def end(load_id: str, prep_result: dict, send_result: dict) -> dict:
    """
    Mechanism: python_callable
    Objective: Finalize workflow session with success status
    """
    logger.info(f"Finalizing workflow session with success status. load_id: {load_id}")
    return {"status": "success", "load_id": load_id}

@task(retries=0)
def email_on_failure(end_result: dict) -> dict:
    """
    Mechanism: notification
    Objective: Send notification email on workflow failure
    """
    logger.info("Sending notification email on workflow failure.")
    # Production: Use smtplib or Prefect notifications to test@gmail.com
    return {"status": "notification_sent", "recipients": "test@gmail.com"}

@flow(name="WF_MAIN_DATASETS_LOAD_L2_TO_L2")
def main_pipeline():
    """
    Main workflow for loading datasets from DWH L2 to L2 with segmentation processing and SAP integration.
    Schedule type: manual
    Start date: 2024-12-22
    Catchup/backfill: False
    Note: For deployment scheduling, configure a cron or interval schedule in the Prefect UI or via `flow.schedule = ...`
    """
    # 1. Wait for L2 full load
    wait_l2 = wait_for_l2_full_load()

    # 2. Get load ID
    load_id = get_load_id(wait_l2)

    # 3. Register workflow
    reg = workflow_registration(load_id)

    # 4. Wait for previous success end
    wait_end = wait_for_success_end()

    # 5. Run session cleanup
    kill_res = run_sys_kill_all_session_pg(wait_end)

    # 6. Parallel execution: Data prep & Segmentation load
    # Using .submit() and .result() for parallelism as requested
    prep_task = run_wf_data_preparation_for_reports.submit(kill_res)
    seg_task = load_ds_client_segmentation.submit(kill_res)

    prep_res = prep_task.result()
    seg_res = seg_task.result()

    # 7. Send flag to SAP
    send_res = send_flg_to_sap(seg_res)

    # 8. End workflow
    end_res = end(load_id, prep_res, send_res)

    # 9. Email on failure (mapped as final step per DAG)
    email_on_failure(end_res)

if __name__ == "__main__":
    main_pipeline()