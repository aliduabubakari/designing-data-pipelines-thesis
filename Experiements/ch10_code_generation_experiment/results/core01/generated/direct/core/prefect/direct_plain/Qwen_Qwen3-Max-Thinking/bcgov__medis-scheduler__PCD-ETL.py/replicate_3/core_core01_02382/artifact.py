from prefect import flow, task
import requests


@task
def check_pcd_sftp_folder(job_template_file: str):
    # Simulate Kubernetes job execution
    # In real use, integrate with Kubernetes API or Prefect's KubernetesJob block
    print(f"Running Kubernetes job from template: {job_template_file}")
    return "sftp_checked"


@task
def check_pcd_shared_folder(job_template_file: str):
    # Simulate Kubernetes job execution
    print(f"Running Kubernetes job from template: {job_template_file}")
    return "shared_folder_checked"


@task
def start_pcd_extract_1():
    # Placeholder for unknown mechanism; assumed to be a trigger or coordination step
    print("Starting PCD Extract Phase 1")
    return "extract_1_started"


@task
def http_request(endpoint: str):
    response = requests.get(endpoint)
    response.raise_for_status()
    return response.json()


@task
def start_pcd_extract_2():
    # Placeholder for unknown mechanism; assumed to be a trigger or coordination step
    print("Starting PCD Extract Phase 2")
    return "extract_2_started"


@task
def pcd_file_upload(job_template_file: str):
    # Simulate Kubernetes job execution
    print(f"Running Kubernetes job from template: {job_template_file}")
    return "files_uploaded"


@task
def etl_notification():
    # Simulate email notification
    print("Sending ETL completion notification email")
    return "notification_sent"


@flow
def pcd_etl():
    # Configuration values (normally from Prefect blocks or environment)
    pcd_emtysftp_job = "pcd_emtysftp_job.yaml"
    pcd_emtydir_job = "pcd_emtydir_job.yaml"
    pcd_job = "pcd_job.yaml"

    # Phase 0: Pre-checks
    sftp_result = check_pcd_sftp_folder(pcd_emtysftp_job)
    shared_result = check_pcd_shared_folder(pcd_emtydir_job).wait_for([sftp_result])

    # Phase 1: Start extract and fan-out HTTP requests
    extract1_result = start_pcd_extract_1().wait_for([shared_result])

    # First wave of HTTP requests
    financial_expense = http_request.submit(endpoint="https://api.pcd/financial_expense")
    upcc_financial = http_request.submit(endpoint="https://api.pcd/upcc_financial")
    chc_financial = http_request.submit(endpoint="https://api.pcd/chc_financial")
    pcn_financial = http_request.submit(endpoint="https://api.pcd/pcn_financial")
    nppcc_financial = http_request.submit(endpoint="https://api.pcd/nppcc_financial")
    fiscal_dates = http_request.submit(endpoint="https://api.pcd/fiscal_dates")
    upcc_pcps = http_request.submit(endpoint="https://api.pcd/upcc_pcps")
    chc_pcps = http_request.submit(endpoint="https://api.pcd/chc_pcps")
    practitioner_role = http_request.submit(endpoint="https://api.pcd/practitioner_role")
    status_tracker = http_request.submit(endpoint="https://api.pcd/status_tracker")

    # Wait for all first-wave tasks to complete before starting extract 2
    extract2_result = start_pcd_extract_2().wait_for([
        financial_expense,
        upcc_financial,
        chc_financial,
        pcn_financial,
        nppcc_financial,
        fiscal_dates,
        upcc_pcps,
        chc_pcps,
        practitioner_role,
        status_tracker,
        extract1_result
    ])

    # Second wave of HTTP requests
    provincial_risk = http_request.submit(endpoint="https://api.pcd/provincial_risk")
    decision_log = http_request.submit(endpoint="https://api.pcd/decision_log")
    ha_hierarchy = http_request.submit(endpoint="https://api.pcd/ha_hierarchy")
    hr_records = http_request.submit(endpoint="https://api.pcd/hr_records")
    uppc_budget = http_request.submit(endpoint="https://api.pcd/uppc_budget")
    chc_budget = http_request.submit(endpoint="https://api.pcd/chc_budget")
    pcn_budget = http_request.submit(endpoint="https://api.pcd/pcn_budget")
    nppcc_budget = http_request.submit(endpoint="https://api.pcd/nppcc_budget")

    # Upload files after all second-wave tasks complete
    upload_result = pcd_file_upload(pcd_job).wait_for([
        provincial_risk,
        decision_log,
        ha_hierarchy,
        hr_records,
        uppc_budget,
        chc_budget,
        pcn_budget,
        nppcc_budget,
        extract2_result
    ])

    # Final notification
    etl_notification().wait_for([upload_result])


# Note: For scheduling, deploy this flow with a CronSchedule or IntervalSchedule
# via `prefect deployment build ...` and `prefect deployment apply ...`
if __name__ == "__main__":
    pcd_etl()