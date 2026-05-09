import time
import logging
from dagster import op, job, Config, Out, Output, Failure

# Configuration classes for steps with parameters
class WaitForL2FullLoadConfig(Config):
    sql_query: str = "select * from md.dwh_flag where flag_cd = 'l1_to_l2_load_successfull' and bussines_date = current_date - 1"
    poke_interval: int = 60

class WaitForSuccessEndConfig(Config):
    external_workflow_id: str = "WF_MAIN_DATASETS_LOAD_L2_TO_L2"
    external_step_id: str = "end"
    poke_interval: int = 100
    execution_delta_days: int = 1

class ExternalWorkflowTriggerConfig(Config):
    target_workflow_id: str
    wait_for_completion: bool = True
    pool: str = "dwh_l2"
    pool_slots: int = 1

class EmailNotificationConfig(Config):
    recipients: str = "test@gmail.com"
    subject: str = "Airflow DAG Execution Failure"

# --- Ops ---

@op
def wait_for_l2_full_load(config: WaitForL2FullLoadConfig) -> str:
    """Mechanism: wait_poll - Wait for L1 to L2 data load completion flag."""
    logging.info(f"Polling query: {config.sql_query} every {config.poke_interval}s")
    # Simulation of polling logic
    time.sleep(1) 
    return "L2_LOAD_READY"

@op
def get_load_id() -> str:
    """Mechanism: python_callable - Generate load identifier for the session."""
    load_id = "LOAD_20241222_001"
    logging.info(f"Generated load_id: {load_id}")
    return load_id

@op
def workflow_registration(load_id: str) -> str:
    """Mechanism: python_callable - Register workflow session in metadata system."""
    logging.info(f"Registering workflow for load_id: {load_id}")
    return load_id

@op
def wait_for_success_end(config: WaitForSuccessEndConfig, load_id: str) -> str:
    """Mechanism: wait_poll - Wait for previous successful execution completion."""
    logging.info(f"Waiting for {config.external_workflow_id}.{config.external_step_id}...")
    time.sleep(1)
    return load_id

@op
def run_sys_kill_all_session_pg(load_id: str) -> str:
    """Mechanism: external_workflow_trigger - Trigger session cleanup workflow."""
    logging.info(f"Triggering target_workflow_id: sys_kill_all_session_pg for {load_id}")
    return load_id

@op
def run_wf_data_preparation_for_reports(load_id: str) -> str:
    """Mechanism: external_workflow_trigger - Trigger data preparation for reports workflow."""
    logging.info(f"Triggering target_workflow_id: wf_data_preparation_for_reports for {load_id}")
    return "REPORTS_PREP_DONE"

@op
def load_ds_client_segmentation(load_id: str) -> str:
    """Mechanism: external_workflow_trigger - Trigger client segmentation data load workflow."""
    logging.info(f"Triggering target_workflow_id: l1_to_l2_p_load_data_ds_client_segmentation_full for {load_id}")
    return "SEGMENTATION_LOAD_DONE"

@op
def send_flg_to_sap(segmentation_status: str) -> str:
    """Mechanism: python_callable - Send completion flag to SAP system."""
    logging.info(f"Sending flag to SAP based on status: {segmentation_status}")
    # Logic would involve accessing wk_export.ds_client_segmentation_last_v
    return "SAP_NOTIFIED"

@op
def end(load_id: str) -> str:
    """Mechanism: python_callable - Finalize workflow session with success status."""
    logging.info(f"Finalizing workflow session for load_id: {load_id} with SUCCESS")
    return load_id

@op
def email_on_failure(load_id: str) -> None:
    """Mechanism: notification - Send notification email on workflow failure."""
    # In Dagster, failure notifications are often handled via sensors or job failure hooks,
    # but here we implement it as an op as per the pipeline description.
    logging.error(f"Sending failure email to test@gmail.com regarding load_id: {load_id}")

# --- Job Definition ---

@job
def wf_main_datasets_load_l2_to_l2() -> None:
    """
    Main workflow for loading datasets from DWH L2 to L2 with segmentation processing and SAP integration.
    """
    # 1. Wait for L2 load
    l2_ready = wait_for_l2_full_load()
    
    # 2. Get Load ID
    load_id = get_load_id()
    
    # 3. Registration
    registered_id = workflow_registration(load_id)
    
    # 4. Wait for previous success
    wait_for_success_end(registered_id)
    
    # 5. Cleanup
    cleanup_id = run_sys_kill_all_session_pg(registered_id)
    
    # 6. Parallel branches: Reports Prep and Client Segmentation
    reports_prep = run_wf_data_preparation_for_reports(cleanup_id)
    
    segmentation_load = load_ds_client_segmentation(cleanup_id)
    
    # 7. SAP Integration (depends on segmentation load)
    sap_status = send_flg_to_sap(segmentation_load)
    
    # 8. End (depends on both branches)
    # Note: The description implies 'end' is the sink for the main flow.
    # We connect 'end' to the completion of the main logic.
    final_status = end(load_id)
    
    # 9. Failure handling (Logic: if any step fails, email_on_failure is triggered)
    # In a real Dagster environment, this is typically handled by a Failure Hook.
    # To follow the explicit topology: 'end' -> 'email_on_failure'
    email_on_failure(final_status)

if __name__ == "__main__":
    wf_main_datasets_load_l2_to_l2.execute_in_process()