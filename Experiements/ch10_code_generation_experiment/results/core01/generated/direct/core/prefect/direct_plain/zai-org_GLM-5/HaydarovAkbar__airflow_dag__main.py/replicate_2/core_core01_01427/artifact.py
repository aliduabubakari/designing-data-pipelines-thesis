"""
Prefect 2.x Flow: WF_MAIN_DATASETS_LOAD_L2_TO_L2
Main workflow for loading datasets from DWH L2 to L2 with segmentation processing and SAP integration
"""

from prefect import flow, task, get_run_logger
import time
from datetime import datetime


@task(retries=0)
def get_load_id() -> str:
    """Generate load identifier for the session."""
    logger = get_run_logger()
    load_id = f"load_{datetime.now().strftime('%Y%m%d_%H%M%S')}"
    logger.info(f"Generated load_id: {load_id}")
    return load_id


@task(retries=0)
def workflow_registration(load_id: str) -> str:
    """Register workflow session in metadata system."""
    logger = get_run_logger()
    logger.info(f"Registering workflow session with load_id: {load_id}")
    registration_id = f"reg_{load_id}"
    logger.info(f"Workflow registered: {registration_id}")
    return registration_id


@task(retries=0)
def end(load_id: str) -> str:
    """Finalize workflow session with success status."""
    logger = get_run_logger()
    logger.info(f"Finalizing workflow session with load_id: {load_id}")
    return f"completed_{load_id}"


@task
def wait_for_l2_full_load() -> bool:
    """
    Wait for L1 to L2 data load completion flag.
    Polls md.dwh_flag table for completion status.
    """
    logger = get_run_logger()
    poke_interval = 60
    max_attempts = 10

    for attempt in range(max_attempts):
        logger.info(f"Checking for L2 full load completion flag (attempt {attempt + 1})")
        # SQL: select * from md.dwh_flag
        #      where flag_cd = 'l1_to_l2_load_successfull'
        #      and bussines_date = current_date - 1
        # In production: execute SQL query against DWH database
        flag_found = True
        if flag_found:
            logger.info("L2 full load completion flag found")
            return True
        time.sleep(poke_interval)

    raise Exception("Timeout waiting for L2 full load completion flag")


@task
def wait_for_success_end() -> bool:
    """
    Wait for previous successful execution completion.
    Checks external workflow WF_MAIN_DATASETS_LOAD_L2_TO_L2 end step status.
    """
    logger = get_run_logger()
    poke_interval = 100
    max_attempts = 10

    for attempt in range(max_attempts):
        logger.info(f"Checking for previous successful execution (attempt {attempt + 1})")
        # external_workflow_id=WF_MAIN_DATASETS_LOAD_L2_TO_L2
        # external_step_id=end
        # execution_delta=1 day
        # In production: query external workflow system for previous run status
        previous_completed = True
        if previous_completed:
            logger.info("Previous successful execution completed")
            return True
        time.sleep(poke_interval)

    raise Exception("Timeout waiting for previous successful execution")


@task(retries=0)
def run_sys_kill_all_session_pg() -> bool:
    """
    Trigger session cleanup workflow.
    External workflow trigger for sys_kill_all_session_pg.
    """
    logger = get_run_logger()
    logger.info("Triggering session cleanup workflow: sys_kill_all_session_pg")
    # target_workflow_id=sys_kill_all_session_pg
    # wait_for_completion=true
    # In production: trigger external Prefect deployment or workflow
    logger.info("Session cleanup workflow completed")
    return True


@task(retries=0)
def run_wf_data_preparation_for_reports() -> bool:
    """
    Trigger data preparation for reports workflow.
    External workflow trigger for wf_data_preparation_for_reports.
    """
    logger = get_run_logger()
    logger.info("Triggering data preparation for reports workflow")
    # target_workflow_id=wf_data_preparation_for_reports
    # wait_for_completion=true
    # pool=dwh_l2, pool_slots=1
    # In production: trigger external Prefect deployment or workflow
    logger.info("Data preparation for reports workflow completed")
    return True


@task(retries=0)
def load_ds_client_segmentation() -> bool:
    """
    Trigger client segmentation data load workflow.
    External workflow trigger for l1_to_l2_p_load_data_ds_client_segmentation_full.
    """
    logger = get_run_logger()
    logger.info("Triggering client segmentation data load workflow")
    # target_workflow_id=l1_to_l2_p_load_data_ds_client_segmentation_full
    # wait_for_completion=true
    # In production: trigger external Prefect deployment or workflow
    logger.info("Client segmentation data load workflow completed")
    return True


@task(retries=0)
def send_flg_to_sap() -> bool:
    """
    Send completion flag to SAP system after client segmentation loading completes.
    Reads from wk_export.ds_client_segmentation_last_v and sends to SAP.
    """
    logger = get_run_logger()
    logger.info("Sending completion flag to SAP system")
    # Input: table wk_export.ds_client_segmentation_last_v
    # In production:
    # 1. Query wk_export.ds_client_segmentation_last_v
    # 2. Send completion flag to SAP system via HTTP API (sap_conn)
    logger.info("Completion flag sent to SAP system")
    return True


@task
def email_on_failure(error_message: str) -> None:
    """
    Send notification email on workflow failure.
    Triggered on failure condition.
    """
    logger = get_run_logger()
    logger.error("Sending failure notification email")
    logger.error("Subject: Airflow DAG Execution Failure")
    logger.error("Recipients: test@gmail.com")
    logger.error(f"Error: {error_message}")
    # In production: use Prefect notifications or email service


@flow(
    name="WF_MAIN_DATASETS_LOAD_L2_TO_L2",
    description="Main workflow for loading datasets from DWH L2 to L2 with segmentation processing and SAP integration"
)
def wf_main_datasets_load_l2_to_l2():
    """
    Main workflow for loading datasets from DWH L2 to L2.

    Topology: mixed (sequential with parallel branches)
    Business domain: data_warehouse

    Schedule: manual (no automatic scheduling)
    Start date: 2024-12-22
    """

    try:
        # Step 1: Wait for L2 full load completion
        wait_result = wait_for_l2_full_load()

        # Step 2: Get load ID
        load_id = get_load_id()

        # Step 3: Register workflow
        registration_result = workflow_registration(load_id)

        # Step 4: Wait for previous successful execution
        wait_success = wait_for_success_end()

        # Step 5: Run session cleanup
        cleanup_result = run_sys_kill_all_session_pg()

        # Step 6: Parallel execution - data preparation and client segmentation
        data_prep_future = run_wf_data_preparation_for_reports.submit()
        client_seg_future = load_ds_client_segmentation.submit()

        # Step 7: Send flag to SAP after client segmentation completes
        send_sap_future = send_flg_to_sap.submit(wait_for=[client_seg_future])

        # Step 8: End workflow (after both parallel branches complete)
        end_result = end.submit(load_id, wait_for=[data_prep_future, send_sap_future])

        return end_result.result()

    except Exception as e:
        # Send failure notification
        email_on_failure(str(e))
        raise


if __name__ == '__main__':
    # For deployment with manual scheduling:
    # prefect deployment build wf_main_datasets_load_l2_to_l2:wf_main_datasets_load_l2_to_l2 \
    #   --name "main-datasets-load-l2-to-l2" \
    #   --schedule None
    # prefect deployment apply wf_main_datasets_load_l2_to_l2-deployment.yaml

    wf_main_datasets_load_l2_to_l2()