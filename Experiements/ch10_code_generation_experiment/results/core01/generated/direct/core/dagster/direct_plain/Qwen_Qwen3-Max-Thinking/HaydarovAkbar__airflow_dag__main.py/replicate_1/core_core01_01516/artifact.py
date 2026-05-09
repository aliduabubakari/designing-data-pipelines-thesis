from dagster import job, op, In, Out, Nothing
import time
import requests


@op
def wait_for_l2_full_load(context):
    # Simulate polling until condition is met
    # In real use, this would query the DWH database
    context.log.info("Polling for L1 to L2 load completion flag...")
    # Simulated success after one check
    return


@op(out={"load_id": Out(str)})
def get_load_id(context) -> str:
    load_id = "LOAD_20241222_001"
    context.log.info(f"Generated load_id: {load_id}")
    return load_id


@op(ins={"load_id": In(str)})
def workflow_registration(context, load_id: str):
    context.log.info(f"Registering workflow with load_id: {load_id}")
    return


@op
def wait_for_success_end(context):
    # Simulate waiting for previous run's 'end' step
    context.log.info("Waiting for previous successful execution to complete...")
    time.sleep(1)  # Simulate wait
    return


@op
def run_sys_kill_all_session_pg(context):
    context.log.info("Triggering sys_kill_all_session_pg workflow...")
    # Simulate external workflow trigger
    return


@op
def run_wf_data_preparation_for_reports(context):
    context.log.info("Triggering wf_data_preparation_for_reports workflow...")
    return


@op
def load_ds_client_segmentation(context):
    context.log.info("Triggering l1_to_l2_p_load_data_ds_client_segmentation_full workflow...")
    return


@op
def send_flg_to_sap(context):
    # Simulate sending flag to SAP using data from wk_export.ds_client_segmentation_last_v
    context.log.info("Sending completion flag to SAP system...")
    # In real use, this would read from the table and make an HTTP call
    try:
        # Example HTTP call stub
        # requests.post("https://sap.example.com/flag", json={"flag": "completed"})
        pass
    except Exception as e:
        context.log.error(f"Failed to send flag to SAP: {e}")
        raise
    return


@op(ins={"load_id": In(str)})
def end(context, load_id: str):
    context.log.info(f"Finalizing workflow with load_id: {load_id}")
    return


@op
def email_on_failure(context):
    context.log.info("Sending failure notification email...")
    # In real use, would send email via SMTP or API
    return


@job
def WF_MAIN_DATASETS_LOAD_L2_TO_L2():
    # Step 1: Wait for L2 full load
    wait_signal = wait_for_l2_full_load()

    # Step 2: Get load ID
    load_id = get_load_id(wait_signal)

    # Step 3: Register workflow
    reg = workflow_registration(load_id)

    # Step 4: Wait for previous success
    wait_prev = wait_for_success_end(reg)

    # Step 5: Run cleanup
    cleanup = run_sys_kill_all_session_pg(wait_prev)

    # Parallel branches after cleanup
    reports = run_wf_data_preparation_for_reports(cleanup)
    seg_load = load_ds_client_segmentation(cleanup)

    # After segmentation load, send flag to SAP
    sap_flag = send_flg_to_sap(seg_load)

    # Both branches converge to end
    final = end(load_id)

    # Failure notification (triggered on failure of any op)
    # In Dagster, error handling is typically done via hooks or sensors;
    # for simplicity, we include it as a final step that depends on all,
    # but note: this won't auto-trigger on failure without additional logic.
    # Since the requirement says "on_failure", we model it as depending on the end,
    # but in practice, you'd use a failure hook. However, per constraints, we use op dependency.
    email_on_failure(final)


if __name__ == "__main__":
    result = WF_MAIN_DATASETS_LOAD_L2_TO_L2.execute_in_process()
    if not result.success:
        # In a real script, you might handle this differently,
        # but the job already includes email_on_failure as a step.
        pass