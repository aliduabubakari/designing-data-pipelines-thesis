from prefect import flow, task
import requests


@task
def check_pcd_sftp_folder(job_template_file: str):
    # Simulate Kubernetes job execution for checking SFTP folder
    # In real use, integrate with Kubernetes API or Prefect's KubernetesJob block
    print(f"Running Kubernetes job with template: {job_template_file}")
    return "sftp_check_complete"


@task
def check_pcd_shared_folder(job_template_file: str):
    # Simulate Kubernetes job execution for checking shared folder
    print(f"Running Kubernetes job with template: {job_template_file}")
    return "shared_check_complete"


@task
def start_pcd_extract_1():
    # Placeholder for unknown mechanism; assumed to be a trigger or coordination step
    print("Starting PCD Extract Phase 1")
    return "extract_1_started"


@task
def http_request(endpoint: str):
    # Generic HTTP GET request task
    response = requests.get(endpoint)
    response.raise_for_status()
    return response.status_code


@task
def start_pcd_extract_2():
    # Placeholder for unknown mechanism; assumed to be a trigger or coordination step
    print("Starting PCD Extract Phase 2")
    return "extract_2_started"


@task
def pcd_file_upload(job_template_file: str):
    # Simulate Kubernetes job for file upload and processing
    print(f"Running Kubernetes job for file upload: {job_template_file}")
    return "upload_complete"


@task
def etl_notification():
    # Send email notification (simplified)
    print("Sending ETL completion notification email")
    return "notification_sent"


@flow
def pcd_etl():
    # Configuration values (normally from Prefect variables or environment)
    pcd_emtysftp_job = "pcd_emtysftp_job.yaml"
    pcd_emtydir_job = "pcd_emtydir_job.yaml"
    pcd_job = "pcd_job.yaml"

    # Phase 0: Pre-checks
    sftp_check = check_pcd_sftp_folder.submit(job_template_file=pcd_emtysftp_job)
    shared_check = check_pcd_shared_folder.submit(
        job_template_file=pcd_emtydir_job, wait_for=[sftp_check]
    )

    # Phase 1: Start extract and run first batch of HTTP requests
    extract_1 = start_pcd_extract_1.submit(wait_for=[shared_check])

    financial_expense = http_request.submit(
        endpoint="https://api.pcd.example/financial_expense", wait_for=[extract_1]
    )
    upcc_financial = http_request.submit(
        endpoint="https://api.pcd.example/upcc_financial", wait_for=[extract_1]
    )
    chc_financial = http_request.submit(
        endpoint="https://api.pcd.example/chc_financial", wait_for=[extract_1]
    )
    pcn_financial = http_request.submit(
        endpoint="https://api.pcd.example/pcn_financial", wait_for=[extract_1]
    )
    nppcc_financial = http_request.submit(
        endpoint="https://api.pcd.example/nppcc_financial", wait_for=[extract_1]
    )
    fiscal_dates = http_request.submit(
        endpoint="https://api.pcd.example/fiscal_dates", wait_for=[extract_1]
    )
    upcc_pcps = http_request.submit(
        endpoint="https://api.pcd.example/upcc_pcps", wait_for=[extract_1]
    )
    chc_pcps = http_request.submit(
        endpoint="https://api.pcd.example/chc_pcps", wait_for=[extract_1]
    )
    practitioner_role = http_request.submit(
        endpoint="https://api.pcd.example/practitioner_role", wait_for=[extract_1]
    )
    status_tracker = http_request.submit(
        endpoint="https://api.pcd.example/status_tracker", wait_for=[extract_1]
    )

    # Phase 2: Start second extract after all first-phase tasks complete
    extract_2 = start_pcd_extract_2.submit(
        wait_for=[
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
        ]
    )

    # Second batch of HTTP requests
    provincial_risk = http_request.submit(
        endpoint="https://api.pcd.example/provincial_risk", wait_for=[extract_2]
    )
    decision_log = http_request.submit(
        endpoint="https://api.pcd.example/decision_log", wait_for=[extract_2]
    )
    ha_hierarchy = http_request.submit(
        endpoint="https://api.pcd.example/ha_hierarchy", wait_for=[extract_2]
    )
    hr_records = http_request.submit(
        endpoint="https://api.pcd.example/hr_records", wait_for=[extract_2]
    )
    uppc_budget = http_request.submit(
        endpoint="https://api.pcd.example/uppc_budget", wait_for=[extract_2]
    )
    chc_budget = http_request.submit(
        endpoint="https://api.pcd.example/chc_budget", wait_for=[extract_2]
    )
    pcn_budget = http_request.submit(
        endpoint="https://api.pcd.example/pcn_budget", wait_for=[extract_2]
    )
    nppcc_budget = http_request.submit(
        endpoint="https://api.pcd.example/nppcc_budget", wait_for=[extract_2]
    )

    # File upload after all second-phase tasks complete
    upload = pcd_file_upload.submit(
        job_template_file=pcd_job,
        wait_for=[
            provincial_risk,
            decision_log,
            ha_hierarchy,
            hr_records,
            uppc_budget,
            chc_budget,
            pcn_budget,
            nppcc_budget,
        ],
    )

    # Final notification
    etl_notification.submit(wait_for=[upload])


# Note: For scheduling, deploy this flow with a CronSchedule or IntervalSchedule
# via `prefect deployment build ...` and `prefect deployment apply ...`
if __name__ == "__main__":
    pcd_etl()