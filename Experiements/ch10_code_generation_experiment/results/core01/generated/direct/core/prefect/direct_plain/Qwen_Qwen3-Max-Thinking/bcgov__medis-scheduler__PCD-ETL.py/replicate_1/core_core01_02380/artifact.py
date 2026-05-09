from prefect import flow, task
from prefect.tasks import task_input_hash
import requests
import time
from typing import Any, Dict, List


@task
def check_pcd_sftp_folder(job_template_file: str):
    # Simulate Kubernetes job execution
    # In real use, integrate with Kubernetes API or Prefect's KubernetesJob block
    print(f"Running Kubernetes job from template: {job_template_file}")
    time.sleep(2)  # Simulate work


@task
def check_pcd_shared_folder(job_template_file: str):
    # Simulate Kubernetes job execution
    print(f"Running Kubernetes job from template: {job_template_file}")
    time.sleep(2)


@task
def start_pcd_extract_1():
    # Placeholder for unknown mechanism; assumed to be a trigger or coordination step
    print("Starting PCD Extract Phase 1")
    time.sleep(1)


@task
def start_pcd_extract_2():
    # Placeholder for unknown mechanism; assumed to be a trigger or coordination step
    print("Starting PCD Extract Phase 2")
    time.sleep(1)


@task(retries=2, retry_delay_seconds=5)
def http_request(endpoint: str) -> Dict[str, Any]:
    response = requests.get(endpoint)
    response.raise_for_status()
    return response.json()


@task
def pcd_file_upload(job_template_file: str):
    # Simulate Kubernetes job for file upload and processing
    print(f"Uploading and processing files via Kubernetes job: {job_template_file}")
    time.sleep(3)


@task
def etl_notification(success: bool):
    status = "succeeded" if success else "failed"
    print(f"Sending email notification: ETL pipeline {status}")
    # In production, integrate with email service (e.g., SMTP, SendGrid)


@flow
def pcd_etl():
    # Assume these values come from Prefect blocks or environment variables
    # For demo, using placeholder strings; in real deployment, use Prefect secrets or blocks
    pcd_emtysftp_job = "pcd_emtysftp_job.yaml"
    pcd_emtydir_job = "pcd_emtydir_job.yaml"
    pcd_job = "pcd_job.yaml"

    # Phase 0: Pre-checks
    check_sftp = check_pcd_sftp_folder.submit(job_template_file=pcd_emtysftp_job)
    check_shared = check_pcd_shared_folder.submit(
        job_template_file=pcd_emtydir_job, wait_for=[check_sftp]
    )

    # Phase 1: Start extract and fan-out to HTTP requests
    start1 = start_pcd_extract_1.submit(wait_for=[check_shared])

    # HTTP requests - first wave
    financial_expense = http_request.submit(
        endpoint="https://api.pcd/financial_expense", wait_for=[start1]
    )
    upcc_financial = http_request.submit(
        endpoint="https://api.pcd/upcc_financial", wait_for=[start1]
    )
    chc_financial = http_request.submit(
        endpoint="https://api.pcd/chc_financial", wait_for=[start1]
    )
    pcn_financial = http_request.submit(
        endpoint="https://api.pcd/pcn_financial", wait_for=[start1]
    )
    nppcc_financial = http_request.submit(
        endpoint="https://api.pcd/nppcc_financial", wait_for=[start1]
    )
    fiscal_dates = http_request.submit(
        endpoint="https://api.pcd/fiscal_dates", wait_for=[start1]
    )
    upcc_pcps = http_request.submit(
        endpoint="https://api.pcd/upcc_pcps", wait_for=[start1]
    )
    chc_pcps = http_request.submit(
        endpoint="https://api.pcd/chc_pcps", wait_for=[start1]
    )
    practitioner_role = http_request.submit(
        endpoint="https://api.pcd/practitioner_role", wait_for=[start1]
    )
    status_tracker = http_request.submit(
        endpoint="https://api.pcd/status_tracker", wait_for=[start1]
    )

    # Phase 2: Start second extract after all first-wave tasks complete
    all_first_wave = [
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
    start2 = start_pcd_extract_2.submit(wait_for=all_first_wave)

    # HTTP requests - second wave
    provincial_risk = http_request.submit(
        endpoint="https://api.pcd/provincial_risk", wait_for=[start2]
    )
    decision_log = http_request.submit(
        endpoint="https://api.pcd/decision_log", wait_for=[start2]
    )
    ha_hierarchy = http_request.submit(
        endpoint="https://api.pcd/ha_hierarchy", wait_for=[start2]
    )
    hr_records = http_request.submit(
        endpoint="https://api.pcd/hr_records", wait_for=[start2]
    )
    uppc_budget = http_request.submit(
        endpoint="https://api.pcd/uppc_budget", wait_for=[start2]
    )
    chc_budget = http_request.submit(
        endpoint="https://api.pcd/chc_budget", wait_for=[start2]
    )
    pcn_budget = http_request.submit(
        endpoint="https://api.pcd/pcn_budget", wait_for=[start2]
    )
    nppcc_budget = http_request.submit(
        endpoint="https://api.pcd/nppcc_budget", wait_for=[start2]
    )

    # Final upload step
    all_second_wave = [
        provincial_risk,
        decision_log,
        ha_hierarchy,
        hr_records,
        uppc_budget,
        chc_budget,
        pcn_budget,
        nppcc_budget,
    ]
    upload = pcd_file_upload.submit(
        job_template_file=pcd_job, wait_for=all_second_wave
    )

    # Notification
    try:
        # Gather all results to ensure no failures
        for task_run in all_first_wave + all_second_wave:
            task_run.result()
        upload.result()
        etl_notification.submit(success=True, wait_for=[upload])
    except Exception:
        etl_notification.submit(success=False, wait_for=[upload])


# Note: For scheduling, deploy this flow with a CronSchedule or IntervalSchedule
# via `prefect deployment build ...` and set schedule in deployment YAML or CLI.
if __name__ == "__main__":
    pcd_etl()