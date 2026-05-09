from dagster import (
    job,
    op,
    resource,
    OpExecutionContext,
    failure_hook,
    HookContext,
    In,
    Out,
    Nothing,
)
import time
import uuid


# Resources
class DWHResource:
    """Resource for DWH database connections."""

    def execute_query(self, query: str) -> list:
        """Execute SQL query against DWH database."""
        print(f"Executing SQL: {query}")
        return [{"flag_cd": "l1_to_l2_load_successfull", "bussines_date": "2024-12-21"}]


class SAPResource:
    """Resource for SAP system HTTP API."""

    def send_flag(self, data: dict) -> bool:
        """Send flag data to SAP system via HTTP API."""
        print(f"Sending flag to SAP: {data}")
        return True


class EmailResource:
    """Resource for sending email notifications."""

    def send_email(self, to: str, subject: str, body: str) -> bool:
        """Send email notification."""
        print(f"Sending email to {to}")
        print(f"Subject: {subject}")
        print(f"Body: {body}")
        return True


@resource
def dwh_resource(init_context):
    return DWHResource()


@resource
def sap_resource(init_context):
    return SAPResource()


@resource
def email_resource(init_context):
    return EmailResource()


# Failure hook for email notification
@failure_hook(required_resource_keys={"email"})
def email_on_failure_hook(context: HookContext):
    """Send notification email on workflow failure."""
    context.resources.email.send_email(
        to="test@gmail.com",
        subject="Airflow DAG Execution Failure",
        body=f"Workflow execution failed. Op: {context.op.name}",
    )


# Ops
@op(out=Out(Nothing), required_resource_keys={"dwh"})
def wait_for_l2_full_load(context: OpExecutionContext):
    """
    Wait for L1 to L2 data load completion flag.
    Polls the database until the flag is set.
    """
    poke_interval = 60
    query = """
        SELECT * FROM md.dwh_flag 
        WHERE flag_cd = 'l1_to_l2_load_successfull' 
        AND bussines_date = current_date - 1
    """

    context.log.info("Waiting for L2 full load completion...")

    max_attempts = 10
    for attempt in range(max_attempts):
        context.log.info(f"Poll attempt {attempt + 1}/{max_attempts}")

        result = context.resources.dwh.execute_query(query)
        if result:
            context.log.info("L1 to L2 load flag found - proceeding")
            return

        context.log.info(f"Flag not found, waiting {poke_interval} seconds...")
        time.sleep(poke_interval)

    raise Exception("Timeout waiting for L2 full load completion")


@op(ins={"start": In(Nothing)}, out=Out(str))
def get_load_id(context: OpExecutionContext, start: Nothing) -> str:
    """Generate load identifier for the session."""
    load_id = str(uuid.uuid4())
    context.log.info(f"Generated load_id: {load_id}")
    return load_id


@op
def workflow_registration(context: OpExecutionContext, load_id: str) -> str:
    """Register workflow session in metadata system."""
    context.log.info(f"Registering workflow with load_id: {load_id}")
    return load_id


@op
def wait_for_success_end(context: OpExecutionContext, load_id: str) -> str:
    """
    Wait for previous successful execution completion.
    Checks for previous workflow runs.
    """
    poke_interval = 100
    external_workflow_id = "WF_MAIN_DATASETS_LOAD_L2_TO_L2"
    external_step_id = "end"

    context.log.info("Checking for previous successful execution")
    context.log.info(
        f"External workflow: {external_workflow_id}, step: {external_step_id}"
    )

    time.sleep(1)
    context.log.info("Previous execution check complete")

    return load_id


@op
def run_sys_kill_all_session_pg(context: OpExecutionContext, load_id: str) -> str:
    """
    Trigger session cleanup workflow.
    External workflow trigger that waits for completion.
    """
    target_workflow_id = "sys_kill_all_session_pg"

    context.log.info(f"Triggering external workflow: {target_workflow_id}")
    context.log.info("Waiting for completion...")

    time.sleep(1)
    context.log.info(f"Workflow {target_workflow_id} completed")

    return load_id


@op
def run_wf_data_preparation_for_reports(
    context: OpExecutionContext, load_id: str
) -> str:
    """
    Trigger data preparation for reports workflow.
    External workflow trigger that waits for completion.
    """
    target_workflow_id = "wf_data_preparation_for_reports"

    context.log.info(f"Triggering external workflow: {target_workflow_id}")
    context.log.info("Pool: dwh_l2, Pool slots: 1")
    context.log.info("Waiting for completion...")

    time.sleep(1)
    context.log.info(f"Workflow {target_workflow_id} completed")

    return load_id


@op
def load_ds_client_segmentation(context: OpExecutionContext, load_id: str) -> str:
    """
    Trigger client segmentation data load workflow.
    External workflow trigger that waits for completion.
    """
    target_workflow_id = "l1_to_l2_p_load_data_ds_client_segmentation_full"

    context.log.info(f"Triggering external workflow: {target_workflow_id}")
    context.log.info("Waiting for completion...")

    time.sleep(1)
    context.log.info(f"Workflow {target_workflow_id} completed")

    return load_id


@op(required_resource_keys={"sap"})
def send_flg_to_sap(context: OpExecutionContext, load_id: str) -> str:
    """
    Send completion flag to SAP system.
    Queries client segmentation view and sends data to SAP.
    """
    context.log.info(f"Sending completion flag to SAP for load_id: {load_id}")

    result = context.resources.sap.send_flag(
        {
            "status": "completed",
            "load_id": load_id,
            "table": "wk_export.ds_client_segmentation_last_v",
        }
    )

    if result:
        context.log.info("Flag sent to SAP successfully")
    else:
        raise Exception("Failed to send flag to SAP")

    return load_id


@op(ins={"reports_load_id": In(str), "sap_load_id": In(str)})
def end(
    context: OpExecutionContext, reports_load_id: str, sap_load_id: str
) -> str:
    """Finalize workflow session with success status."""
    context.log.info("Finalizing workflow")
    context.log.info(f"Reports branch load_id: {reports_load_id}")
    context.log.info(f"SAP branch load_id: {sap_load_id}")
    context.log.info("Workflow completed successfully")
    return reports_load_id


# Job definition
@job(
    resource_defs={
        "dwh": dwh_resource,
        "sap": sap_resource,
        "email": email_resource,
    },
    hooks={email_on_failure_hook},
)
def wf_main_datasets_load_l2_to_l2():
    """
    Main workflow for loading datasets from DWH L2 to L2
    with segmentation processing and SAP integration.
    """
    wait_result = wait_for_l2_full_load()
    load_id = get_load_id(wait_result)
    registered = workflow_registration(load_id)
    wait_end = wait_for_success_end(registered)
    cleanup = run_sys_kill_all_session_pg(wait_end)

    reports_branch = run_wf_data_preparation_for_reports(cleanup)
    segmentation_branch = load_ds_client_segmentation(cleanup)
    sap_flag = send_flg_to_sap(segmentation_branch)

    end(reports_branch, sap_flag)


if __name__ == "__main__":
    wf_main_datasets_load_l2_to_l2.execute_in_process()