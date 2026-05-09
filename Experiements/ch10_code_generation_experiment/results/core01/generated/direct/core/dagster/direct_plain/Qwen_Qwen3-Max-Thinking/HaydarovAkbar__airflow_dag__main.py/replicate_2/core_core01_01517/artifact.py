import time
from typing import Any, Dict

from dagster import (
    job,
    op,
    In,
    Out,
    Nothing,
    resource,
    Field,
    StringSource,
)


# --- Resource Stubs (minimal for execution) ---

@resource(
    config_schema={
        "host": Field(StringSource, is_required=False, default_value="localhost"),
        "port": Field(int, is_required=False, default_value=5432),
    }
)
def dwh_resource(context):
    # Placeholder for DWH connection
    return context.resource_config


@resource(
    config_schema={
        "base_url": Field(StringSource, is_required=True),
        "auth_token": Field(StringSource, is_required=False, default_value=""),
    }
)
def sap_resource(context):
    # Placeholder for SAP connection
    return context.resource_config


# --- Ops (Steps) ---

@op
def wait_for_l2_full_load(context, dwh: Dict[str, Any]) -> Nothing:
    """Wait for L1 to L2 data load completion flag."""
    # Simulate polling
    context.log.info("Polling for L1->L2 load success flag...")
    # In real use, this would query the DWH using dwh resource
    time.sleep(1)  # Simulate wait
    context.log.info("L1->L2 load flag found.")


@op(out=Out(str))
def get_load_id(context) -> str:
    """Generate load identifier for the session."""
    load_id = "load_12345"
    context.log.info(f"Generated load_id: {load_id}")
    return load_id


@op(ins={"load_id": In(str)})
def workflow_registration(context, load_id: str) -> Nothing:
    """Register workflow session in metadata system."""
    context.log.info(f"Registering workflow with load_id: {load_id}")


@op
def wait_for_success_end(context) -> Nothing:
    """Wait for previous successful execution completion."""
    context.log.info("Waiting for previous run's 'end' step to succeed...")
    time.sleep(1)  # Simulate wait


@op
def run_sys_kill_all_session_pg(context) -> Nothing:
    """Trigger session cleanup workflow."""
    context.log.info("Triggering sys_kill_all_session_pg workflow...")


@op
def run_wf_data_preparation_for_reports(context) -> Nothing:
    """Trigger data preparation for reports workflow."""
    context.log.info("Triggering wf_data_preparation_for_reports workflow...")


@op
def load_ds_client_segmentation(context) -> Nothing:
    """Trigger client segmentation data load workflow."""
    context.log.info("Triggering l1_to_l2_p_load_data_ds_client_segmentation_full workflow...")


@op(ins={"dummy_input": In(Nothing)})
def send_flg_to_sap(context, dummy_input: Nothing) -> Nothing:
    """Send completion flag to SAP system."""
    context.log.info("Sending flag to SAP system...")


@op(ins={"load_id": In(str)})
def end(context, load_id: str) -> Nothing:
    """Finalize workflow session with success status."""
    context.log.info(f"Finalizing workflow with load_id: {load_id}")


@op
def email_on_failure(context) -> Nothing:
    """Send notification email on workflow failure."""
    context.log.error("Sending failure email to test@gmail.com")


# --- Job Definition ---

@job(
    resource_defs={
        "dwh": dwh_resource,
        "sap": sap_resource,
    }
)
def WF_MAIN_DATASETS_LOAD_L2_TO_L2():
    # Step 1: Wait for L2 full load
    wait_signal = wait_for_l2_full_load()

    # Step 2: Get load ID
    load_id = get_load_id(wait_signal)

    # Step 3: Register workflow
    reg_signal = workflow_registration(load_id)

    # Step 4: Wait for previous success
    wait_prev = wait_for_success_end(reg_signal)

    # Step 5: Run cleanup
    cleanup_done = run_sys_kill_all_session_pg(wait_prev)

    # Parallel branches after cleanup
    reports_done = run_wf_data_preparation_for_reports(cleanup_done)
    seg_done = load_ds_client_segmentation(cleanup_done)

    # After segmentation, send flag to SAP
    sap_done = send_flg_to_sap(seg_done)

    # Both branches converge to 'end'
    end_op1 = end(load_id).map(lambda _: reports_done)  # Wait for reports
    end_op2 = end(load_id).map(lambda _: sap_done)      # Wait for SAP

    # Failure notification (triggered on any failure in the job)
    # In Dagster, this is typically handled via hooks or sensors, but per constraints,
    # we include it as a final op that depends on the end steps.
    # However, since it's on_failure, we cannot express it as a normal dependency.
    # As a minimal safe default, we make it depend on both end paths to simulate.
    email_on_failure(end_op1)
    email_on_failure(end_op2)


# --- Local Execution ---

if __name__ == "__main__":
    result = WF_MAIN_DATASETS_LOAD_L2_TO_L2.execute_in_process(
        run_config={
            "resources": {
                "dwh": {"config": {"host": "localhost", "port": 5432}},
                "sap": {"config": {"base_url": "https://sap.example.com"}},
            }
        }
    )
    if not result.success:
        print("Job failed!")