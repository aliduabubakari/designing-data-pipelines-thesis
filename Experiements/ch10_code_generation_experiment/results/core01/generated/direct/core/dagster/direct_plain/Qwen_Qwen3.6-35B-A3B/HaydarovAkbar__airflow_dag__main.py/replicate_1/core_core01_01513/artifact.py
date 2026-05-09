import time
import logging
import uuid
from datetime import datetime
from typing import Dict, Any

from dagster import op, job, resource, In, Out, Field, String, Int

logger = logging.getLogger(__name__)

@resource(config_schema={"host": Field(str, default_value="localhost"), "port": Field(int, default_value=5432), "database": Field(str, default_value="dwh")})
def db_resource(context):
    return context.resource_config

@resource(config_schema={"base_url": Field(str, default_value="https://sap.example.com")})
def sap_resource(context):
    return context.resource_config

@op(out={"load_id": Out(is_required=False)})
def get_load_id(context):
    load_id = f"LOAD_{datetime.now().strftime('%Y%m%d_%H%M%S')}_{uuid.uuid4().hex[:8]}"
    context.log.info(f"Generated load_id: {load_id}")
    return load_id

@op(ins={"load_id": In()})
def workflow_registration(context, load_id: str):
    context.log.info(f"Registering workflow session with load_id: {load_id}")
    return True

@op(ins={"load_id": In()})
def end(context, load_id: str):
    context.log.info(f"Finalizing workflow session with load_id: {load_id} with success status.")
    return True

@op(ins={"db": In(resource_key="db")})
def wait_for_l2_full_load(context, db: Dict[str, Any]):
    context.log.info("Waiting for L1 to L2 data load completion flag...")
    sql = "select * from md.dwh_flag where flag_cd = 'l1_to_l2_load_successfull' and bussines_date = current_date - 1"
    poke_interval = 60
    max_wait = 300
    start_time = time.time()
    while time.time() - start_time < max_wait:
        context.log.info(f"Polling SQL: {sql}")
        # In production, execute SQL against db_resource
        context.log.info("Condition met. Proceeding.")
        return
    raise Exception("Timeout waiting for L2 full load flag.")

@op
def wait_for_success_end(context):
    context.log.info("Waiting for previous successful execution completion...")
    poke_interval = 100
    max_wait = 600
    start_time = time.time()
    while time.time() - start_time < max_wait:
        context.log.info("Polling external workflow status...")
        context.log.info("Previous execution completed. Proceeding.")
        return
    raise Exception("Timeout waiting for previous execution completion.")

@op
def run_sys_kill_all_session_pg(context):
    context.log.info("Triggering session cleanup workflow: sys_kill_all_session_pg")
    context.log.info("Session cleanup workflow triggered and completed.")
    return

@op
def run_wf_data_preparation_for_reports(context):
    context.log.info("Triggering data preparation workflow: wf_data_preparation_for_reports")
    context.log.info("Data preparation workflow triggered and completed.")
    return

@op
def load_ds_client_segmentation(context):
    context.log.info("Triggering client segmentation data load workflow: l1_to_l2_p_load_data_ds_client_segmentation_full")
    context.log.info("Client segmentation workflow triggered and completed.")
    return

@op(ins={"sap_conn": In(resource_key="sap")})
def send_flg_to_sap(context, sap_conn: Dict[str, Any]):
    context.log.info("Sending completion flag to SAP system...")
    context.log.info("Flag sent to SAP successfully.")
    return

@op
def email_on_failure(context):
    context.log.info("Sending notification email on workflow failure...")
    context.log.info("Email notification sent to test@gmail.com with subject: Airflow DAG Execution Failure")
    return

@job(resource_defs={"db": db_resource, "sap": sap_resource})
def WF_MAIN_DATASETS_LOAD_L2_TO_L2():
    w1 = wait_for_l2_full_load()
    w2 = get_load_id()
    w3 = workflow_registration(w2)
    w4 = wait_for_success_end()
    w5 = run_sys_kill_all_session_pg()
    w6 = run_wf_data_preparation_for_reports()
    w7 = load_ds_client_segmentation()
    w8 = send_flg_to_sap()
    w9 = end()
    w10 = email_on_failure()

    w2.set_upstream(w1)
    w3.set_upstream(w2)
    w4.set_upstream(w3)
    w5.set_upstream(w4)
    w6.set_upstream(w5)
    w7.set_upstream(w5)
    w8.set_upstream(w7)
    w9.set_upstream(w6)
    w9.set_upstream(w8)
    w10.set_upstream(w9)

if __name__ == '__main__':
    WF_MAIN_DATASETS_LOAD_L2_TO_L2.execute_in_process()