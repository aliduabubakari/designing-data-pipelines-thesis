import time
import logging
import uuid
from datetime import datetime
from dagster import op, job, resource, In, Out

logger = logging.getLogger(__name__)

# Resource: DWH Database connection stub
@resource
def dwh_db_resource(init_context):
    class DWHDB:
        def query(self, sql):
            logger.info(f"[DWH] Executing SQL: {sql}")
            # Simulate successful flag check for polling
            if "l1_to_l2_load_successfull" in sql:
                return [{"flag_cd": "l1_to_l2_load_successfull", "bussines_date": datetime.now().date()}]
            return []
    return DWHDB()

# Resource: SAP HTTP connection stub
@resource
def sap_conn_resource(init_context):
    class SAPConn:
        def send_flag(self, payload):
            logger.info(f"[SAP] Sending HTTP request: {payload}")
            # Simulate requests.post(...)
            return True
    return SAPConn()

@op
def wait_for_l2_full_load(context):
    """Mechanism: wait_poll -> sql_query"""
    logger.info("Waiting for L1 to L2 data load completion flag...")
    sql = "select * from md.dwh_flag where flag_cd = 'l1_to_l2_load_successfull' and bussines_date = current_date - 1"
    poke_interval = 60
    while True:
        rows = context.resources.dwh_db.query(sql)
        if rows:
            logger.info("L2 full load flag found. Proceeding.")
            break
        logger.info(f"No flag found. Sleeping for {poke_interval}s...")
        time.sleep(poke_interval)

@op(out=Out("load_id"))
def get_load_id():
    """Mechanism: python_callable"""
    load_id = f"LOAD_{datetime.now().strftime('%Y%m%d_%H%M%S')}_{uuid.uuid4().hex[:8]}"
    logger.info(f"Generated load ID: {load_id}")
    return load_id

@op(ins={"load_id": In("load_id")})
def workflow_registration(load_id):
    """Mechanism: python_callable"""
    logger.info(f"Registering workflow session in metadata system. Load ID: {load_id}")
    return load_id

@op(ins={"load_id": In("load_id")})
def wait_for_success_end(load_id):
    """Mechanism: wait_poll -> external_workflow_trigger"""
    logger.info(f"Waiting for previous successful execution completion (load_id: {load_id})...")
    external_workflow_id = "WF_MAIN_DATASETS_LOAD_L2_TO_L2"
    external_step_id = "end"
    poke_interval = 100
    execution_delta = "1 day"
    logger.info(f"Polling for {external_workflow_id}.{external_step_id} completion (delta: {execution_delta}, interval: {poke_interval}s)...")
    # Simulate polling loop
    time.sleep(poke_interval)
    logger.info("Previous execution completed successfully.")
    return load_id

@op(ins={"load_id": In("load_id")})
def run_sys_kill_all_session_pg(load_id):
    """Mechanism: external_workflow_trigger"""
    logger.info(f"Triggering session cleanup workflow (load_id: {load_id})...")
    target_workflow_id = "sys_kill_all_session_pg"
    logger.info(f"Triggered {target_workflow_id} with wait_for_completion=true")
    return load_id

@op(ins={"load_id": In("load_id")})
def run_wf_data_preparation_for_reports(load_id):
    """Mechanism: external_workflow_trigger"""
    logger.info(f"Triggering data preparation for reports workflow (load_id: {load_id})...")
    target_workflow_id = "wf_data_preparation_for_reports"
    pool = "dwh_l2"
    pool_slots = 1
    logger.info(f"Triggered {target_workflow_id} with wait_for_completion=true, pool={pool}, pool_slots={pool_slots}")
    return load_id

@op(ins={"load_id": In("load_id")})
def load_ds_client_segmentation(load_id):
    """Mechanism: external_workflow_trigger"""
    logger.info(f"Triggering client segmentation data load workflow (load_id: {load_id})...")
    target_workflow_id = "l1_to_l2_p_load_data_ds_client_segmentation_full"
    logger.info(f"Triggered {target_workflow_id} with wait_for_completion=true")
    return load_id

@op(ins={"load_id": In("load_id")})
def send_flg_to_sap(context, load_id):
    """Mechanism: python_callable -> http_request"""
    logger.info(f"Sending completion flag to SAP system (load_id: {load_id})...")
    table = "wk_export.ds_client_segmentation_last_v"
    payload = {"table": table, "load_id": load_id, "status": "completed"}
    context.resources.sap_conn.send_flag(payload)
    logger.info("Flag sent to SAP successfully.")
    return load_id

@op(ins={"load_id": In("load_id")})
def end(load_id):
    """Mechanism: python_callable"""
    logger.info(f"Finalizing workflow session with success status. Load ID: {load_id}")
    return load_id

@op(ins={"load_id": In("load_id")})
def email_on_failure(load_id):
    """Mechanism: notification"""
    logger.info(f"Sending notification email on workflow failure (load_id: {load_id})...")
    recipients = "test@gmail.com"
    subject = "Airflow DAG Execution Failure"
    logger.info(f"Email notification sent to {recipients} with subject: {subject}")
    return load_id

@job(
    resource_defs={
        "dwh_db": dwh_db_resource,
        "sap_conn": sap_conn_resource
    }
)
def wf_main_datasets_load_l2_to_l2():
    wait_for_l2_full_load()
    load_id = get_load_id()
    workflow_registration(load_id)
    wait_for_success_end(load_id)
    run_sys_kill_all_session_pg(load_id)
    run_wf_data_preparation_for_reports()
    load_ds_client_segmentation()
    send_flg_to_sap(load_ds_client_segmentation())
    end(run_wf_data_preparation_for_reports())
    email_on_failure(end(run_wf_data_preparation_for_reports()))

if __name__ == "__main__":
    wf_main_datasets_load_l2_to_l2.execute_in_process()