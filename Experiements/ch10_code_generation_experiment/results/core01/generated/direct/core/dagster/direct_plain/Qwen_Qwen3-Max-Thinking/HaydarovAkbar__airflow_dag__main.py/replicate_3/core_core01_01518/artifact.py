from dagster import job, op, In, Out, Nothing
import time
import requests

# Stub resources / configs (minimal safe defaults)
class DwhResource:
    def execute_query(self, query):
        # Simulate query execution
        return [{"flag_cd": "l1_to_l2_load_successfull"}]

class SapResource:
    def send_flag(self, data):
        # Simulate sending flag to SAP
        return True

@op
def wait_for_l2_full_load(context):
    """Wait for L1 to L2 data load completion flag."""
    dwh = DwhResource()
    poke_interval = 60
    max_retries = 10  # avoid infinite loop in example
    for _ in range(max_retries):
        result = dwh.execute_query(
            "select * from md.dwh_flag where flag_cd = 'l1_to_l2_load_successfull' and bussines_date = current_date - 1"
        )
        if result:
            context.log.info("L2 full load flag found.")
            return
        context.log.info(f"Flag not found. Sleeping for {poke_interval} seconds...")
        time.sleep(poke_interval)
    raise Exception("Timed out waiting for L2 full load flag.")

@op(out=Out(str))
def get_load_id() -> str:
    """Generate load identifier for the session."""
    return "LOAD_ID_12345"

@op(ins={"load_id": In(str)})
def workflow_registration(load_id: str):
    """Register workflow session in metadata system."""
    # Simulate registration
    pass

@op
def wait_for_success_end(context):
    """Wait for previous successful execution completion."""
    poke_interval = 100
    max_retries = 5
    for _ in range(max_retries):
        # Simulate checking external workflow status
        # In real use, this would query an external system
        context.log.info("Checking for previous successful run...")
        time.sleep(poke_interval)
        # Assume success after first check for demo
        return
    raise Exception("Previous run not found as successful.")

@op
def run_sys_kill_all_session_pg():
    """Trigger session cleanup workflow."""
    # Simulate triggering external workflow
    pass

@op
def run_wf_data_preparation_for_reports():
    """Trigger data preparation for reports workflow."""
    # Simulate triggering external workflow
    pass

@op
def load_ds_client_segmentation():
    """Trigger client segmentation data load workflow."""
    # Simulate triggering external workflow
    pass

@op
def send_flg_to_sap():
    """Send completion flag to SAP system."""
    sap = SapResource()
    # Simulate reading from table wk_export.ds_client_segmentation_last_v
    sap.send_flag({"status": "completed"})

@op(ins={"load_id": In(str)})
def end(load_id: str):
    """Finalize workflow session with success status."""
    # Simulate finalization
    pass

@op
def email_on_failure(context):
    """Send notification email on workflow failure."""
    try:
        # Simulate sending email
        context.log.info("Sending failure email to test@gmail.com")
    except Exception as e:
        context.log.error(f"Failed to send email: {e}")

@job
def WF_MAIN_DATASETS_LOAD_L2_TO_L2():
    # Define dependencies
    load_id = get_load_id()
    wait_for_l2_full_load()
    workflow_registration(load_id)
    wait_for_success_end()
    run_sys_kill_all_session_pg()
    
    # Parallel branches
    reports = run_wf_data_preparation_for_reports()
    segmentation = load_ds_client_segmentation()
    sap_flag = send_flg_to_sap()
    
    # Join branches
    end_op = end(load_id)
    
    # Failure notification (always runs after end, but only triggers on failure in real orchestrator)
    email_on_failure()
    
    # Explicit dependency wiring
    wait_for_l2_full_load >> load_id
    load_id >> workflow_registration
    workflow_registration >> wait_for_success_end
    wait_for_success_end >> run_sys_kill_all_session_pg
    run_sys_kill_all_session_pg >> [reports, segmentation]
    segmentation >> sap_flag
    [reports, sap_flag] >> end_op
    end_op >> email_on_failure

if __name__ == "__main__":
    WF_MAIN_DATASETS_LOAD_L2_TO_L2.execute_in_process()