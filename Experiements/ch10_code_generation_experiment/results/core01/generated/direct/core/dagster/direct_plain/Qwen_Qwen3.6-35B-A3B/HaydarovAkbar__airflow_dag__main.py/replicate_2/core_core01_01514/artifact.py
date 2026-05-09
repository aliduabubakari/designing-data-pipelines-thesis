import time
import requests
import smtplib
from email.mime.text import MIMEText
from dagster import op, job, graph, resource, In, Out, String

# Minimal resource stubs for external systems
@resource
def dwh_resource(context):
    """Stub for DWH database connection."""
    return {"host": "dwh_host", "port": 5432, "db": "dwh"}

@resource
def sap_resource(context):
    """Stub for SAP HTTP API connection."""
    return {"url": "https://sap.example.com/api", "token": "stub_token"}

@op(out=Out(String))
def get_load_id():
    """Generate load identifier for the session."""
    return "load_id_20241222_001"

@op(ins={"load_id": In(String)})
def workflow_registration(load_id):
    """Register workflow session in metadata system."""
    pass

@op(ins={"load_id": In(String)})
def end(load_id):
    """Finalize workflow session with success status."""
    pass

@op(ins={"load_id": In(String)})
def wait_for_l2_full_load(load_id, context):
    """Wait for L1 to L2 data load completion flag. Mechanism: wait_poll."""
    max_attempts = 10
    for attempt in range(max_attempts):
        # Simulate SQL: select * from md.dwh_flag where flag_cd = 'l1_to_l2_load_successfull' ...
        if _check_dwh_flag(context.resources.dwh, "l1_to_l2_load_successfull"):
            context.log.info("L2 full load flag detected.")
            return
        context.log.info(f"Waiting for L2 load... attempt {attempt + 1}")
        time.sleep(60)
    raise Exception("Timeout waiting for L2 full load completion.")

def _check_dwh_flag(dwh_conn, flag_cd):
    # Stub DB query execution
    return True

@op(ins={"load_id": In(String)})
def wait_for_success_end(load_id, context):
    """Wait for previous successful execution completion. Mechanism: wait_poll."""
    max_attempts = 10
    for attempt in range(max_attempts):
        # Simulate checking external workflow status
        if _check_external_workflow_status("WF_MAIN_DATASETS_LOAD_L2_TO_L2", "end"):
            context.log.info("Previous execution completed.")
            return
        context.log.info(f"Waiting for previous execution... attempt {attempt + 1}")
        time.sleep(100)
    raise Exception("Timeout waiting for previous execution completion.")

def _check_external_workflow_status(wf_id, step_id):
    # Stub external workflow status check
    return True

@op(ins={"load_id": In(String)})
def run_sys_kill_all_session_pg(load_id, context):
    """Trigger session cleanup workflow. Mechanism: external_workflow_trigger."""
    context.log.info(f"Triggering sys_kill_all_session_pg for load {load_id}")
    # Simulate wait_for_completion
    return True

@op(ins={"load_id": In(String)})
def run_wf_data_preparation_for_reports(load_id, context):
    """Trigger data preparation for reports workflow. Mechanism: external_workflow_trigger."""
    context.log.info(f"Triggering wf_data_preparation_for_reports for load {load_id}")
    # Simulate pool/slot handling
    return True

@op(ins={"load_id": In(String)})
def load_ds_client_segmentation(load_id, context):
    """Trigger client segmentation data load workflow. Mechanism: external_workflow_trigger."""
    context.log.info(f"Triggering l1_to_l2_p_load_data_ds_client_segmentation_full for load {load_id}")
    # Simulate wait_for_completion
    return True

@op(ins={"load_id": In(String)})
def send_flg_to_sap(load_id, context):
    """Send completion flag to SAP system. Mechanism: python_callable."""
    table_path = "wk_export.ds_client_segmentation_last_v"
    context.log.info(f"Sending flag for {table_path} to SAP")
    try:
        requests.post(
            "https://sap.example.com/api/flag",
            json={"table": table_path, "status": "success"},
            headers={"Authorization": f"Bearer {context.resources.sap.token}"}
        )
    except Exception as e:
        context.log.error(f"SAP HTTP request failed: {e}")

@op(ins={"load_id": In(String)})
def email_on_failure(load_id, context):
    """Send notification email on workflow failure. Mechanism: notification.
    Note: In production Dagster, failure notifications are typically handled via job-level failure handlers or sensors.
    Implemented as a step here per pipeline description."""
    recipients = ["test@gmail.com"]
    subject = "Airflow DAG Execution Failure"
    body = f"Workflow {load_id} failed. Please check logs."
    msg = MIMEText(body)
    msg["Subject"] = subject
    msg["From"] = "dagster@example.com"
    msg["To"] = ", ".join(recipients)
    try:
        with smtplib.SMTP("localhost", 25) as server:
            server.sendmail("dagster@example.com", recipients, msg.as_string())
        context.log.info("Failure notification email sent.")
    except Exception as e:
        context.log.error(f"Failed to send email: {e}")

@graph
def wf_main_datasets_load_l2_to_l2_graph():
    load_id = get_load_id()
    workflow_registration(load_id)
    wait_for_l2_full_load(load_id)
    wait_for_success_end(load_id)
    run_sys_kill_all_session_pg(load_id)
    run_wf_data_preparation_for_reports(load_id)
    load_ds_client_segmentation(load_id)
    send_flg_to_sap(load_id)
    end(load_id)
    email_on_failure(load_id)

@job(
    resource_defs={"dwh": dwh_resource, "sap": sap_resource},
    name="WF_MAIN_DATASETS_LOAD_L2_TO_L2"
)
def wf_main_datasets_load_l2_to_l2():
    return wf_main_datasets_load_l2_to_l2_graph()

if __name__ == '__main__':
    wf_main_datasets_load_l2_to_l2.execute_in_process()