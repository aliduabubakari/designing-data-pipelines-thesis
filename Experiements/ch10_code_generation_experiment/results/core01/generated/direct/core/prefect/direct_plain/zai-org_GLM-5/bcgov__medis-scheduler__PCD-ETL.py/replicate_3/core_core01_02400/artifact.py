"""
PCD ETL Pipeline - Prefect 2.x Flow
Pipeline ID: bcgov__medis-scheduler__PCD-ETL.py
Purpose: ETL pipeline for PCD data with multiple HTTP API calls and Kubernetes job
"""

import subprocess
from typing import Any, Dict, List

import requests
from prefect import flow, task

# Configuration constants
PCD_API_BASE_URL = "https://api.pcd.example.com"
PCD_SFTP_JOB_TEMPLATE = "/etc/pcd/jobs/sftp-check.yaml"
PCD_SHARED_FOLDER_JOB_TEMPLATE = "/etc/pcd/jobs/shared-folder-check.yaml"
PCD_UPLOAD_JOB_TEMPLATE = "/etc/pcd/jobs/pcd-upload.yaml"

# HTTP endpoints configuration
ENDPOINTS = {
    "financial_expense": f"{PCD_API_BASE_URL}/financial-expense",
    "upcc_financial_reporting": f"{PCD_API_BASE_URL}/upcc/financial-reporting",
    "chc_financial_reporting": f"{PCD_API_BASE_URL}/chc/financial-reporting",
    "pcn_financial_reporting": f"{PCD_API_BASE_URL}/pcn/financial-reporting",
    "nppcc_financial_reporting": f"{PCD_API_BASE_URL}/nppcc/financial-reporting",
    "fiscal_year_reporting_dates": f"{PCD_API_BASE_URL}/fiscal-year/reporting-dates",
    "upcc_pcps": f"{PCD_API_BASE_URL}/upcc/primary-care-patient-services",
    "chc_pcps": f"{PCD_API_BASE_URL}/chc/primary-care-patient-services",
    "practitioner_role_mapping": f"{PCD_API_BASE_URL}/practitioner/role-mapping",
    "status_tracker": f"{PCD_API_BASE_URL}/status-tracker",
    "hr_records": f"{PCD_API_BASE_URL}/hr/records",
    "provincial_risk_tracking": f"{PCD_API_BASE_URL}/provincial/risk-tracking",
    "decision_log": f"{PCD_API_BASE_URL}/decision-log",
    "ha_hierarchy": f"{PCD_API_BASE_URL}/health-authority/hierarchy",
    "upcc_budget": f"{PCD_API_BASE_URL}/upcc/budget",
    "chc_budget": f"{PCD_API_BASE_URL}/chc/budget",
    "pcn_budget": f"{PCD_API_BASE_URL}/pcn/budget",
    "nppcc_budget": f"{PCD_API_BASE_URL}/nppcc/budget",
}

# Email notification settings
EMAIL_FROM = "pcd-etl@example.com"
EMAIL_TO = ["data-team@example.com"]


@task(name="check_pcd_sftp_folder", retries=3, retry_delay_seconds=60)
def check_pcd_sftp_folder(job_template_file: str) -> Dict[str, Any]:
    """
    Check PCD SFTP folder for data availability using Kubernetes job.

    Args:
        job_template_file: Path to the Kubernetes job template file.

    Returns:
        Dict containing job status and results.
    """
    try:
        result = subprocess.run(
            ["kubectl", "apply", "-f", job_template_file],
            capture_output=True,
            text=True,
            check=True
        )
        return {
            "status": "success",
            "job_name": "pcd-sftp-check",
            "output": result.stdout
        }
    except subprocess.CalledProcessError as e:
        raise RuntimeError(f"Failed to check PCD SFTP folder: {e.stderr}")


@task(name="check_pcd_shared_folder", retries=3, retry_delay_seconds=60)
def check_pcd_shared_folder(job_template_file: str) -> Dict[str, Any]:
    """
    Check PCD shared folder for data availability using Kubernetes job.

    Args:
        job_template_file: Path to the Kubernetes job template file.

    Returns:
        Dict containing job status and results.
    """
    try:
        result = subprocess.run(
            ["kubectl", "apply", "-f", job_template_file],
            capture_output=True,
            text=True,
            check=True
        )
        return {
            "status": "success",
            "job_name": "pcd-shared-folder-check",
            "output": result.stdout
        }
    except subprocess.CalledProcessError as e:
        raise RuntimeError(f"Failed to check PCD shared folder: {e.stderr}")


@task(name="start_pcd_extract_1")
def start_pcd_extract_1() -> Dict[str, Any]:
    """
    Start first phase of PCD data extraction.
    Coordination task that triggers parallel data extraction.

    Returns:
        Dict containing extraction phase status.
    """
    return {
        "status": "started",
        "phase": 1,
        "message": "PCD Extract Phase 1 initiated"
    }


@task(name="start_pcd_extract_2")
def start_pcd_extract_2() -> Dict[str, Any]:
    """
    Start second phase of PCD data extraction.
    Coordination task that triggers parallel data extraction.

    Returns:
        Dict containing extraction phase status.
    """
    return {
        "status": "started",
        "phase": 2,
        "message": "PCD Extract Phase 2 initiated"
    }


@task(name="http_request", retries=3, retry_delay_seconds=30)
def http_request(endpoint: str, timeout: int = 30) -> Dict[str, Any]:
    """
    Perform HTTP request to PCD API endpoint.

    Args:
        endpoint: The API endpoint URL.
        timeout: Request timeout in seconds.

    Returns:
        Dict containing response data.
    """
    try:
        response = requests.get(endpoint, timeout=timeout)
        response.raise_for_status()
        return {
            "status": "success",
            "endpoint": endpoint,
            "data": response.json()
        }
    except requests.RequestException as e:
        raise RuntimeError(f"HTTP request failed for {endpoint}: {str(e)}")


@task(name="pcd_file_upload", retries=3, retry_delay_seconds=60)
def pcd_file_upload(job_template_file: str) -> Dict[str, Any]:
    """
    Upload and process PCD files using Kubernetes job.

    Args:
        job_template_file: Path to the Kubernetes job template file.

    Returns:
        Dict containing upload status.
    """
    try:
        result = subprocess.run(
            ["kubectl", "apply", "-f", job_template_file],
            capture_output=True,
            text=True,
            check=True
        )
        return {
            "status": "success",
            "job_name": "pcd-file-upload",
            "output": result.stdout
        }
    except subprocess.CalledProcessError as e:
        raise RuntimeError(f"Failed to upload PCD files: {e.stderr}")


@task(name="etl_notification")
def etl_notification(
    success: bool,
    message: str,
    recipients: List[str] = None
) -> Dict[str, Any]:
    """
    Send email notification based on pipeline execution results.

    Args:
        success: Whether the pipeline succeeded.
        message: Notification message.
        recipients: List of email recipients.

    Returns:
        Dict containing notification status.
    """
    if recipients is None:
        recipients = EMAIL_TO

    status = "SUCCESS" if success else "FAILURE"
    subject = f"PCD ETL Pipeline - {status}"
    body = f"""
    PCD ETL Pipeline Execution Report

    Status: {status}
    Message: {message}

    This is an automated notification from the PCD ETL Pipeline.
    """

    # Log notification (in production, integrate with email service)
    print(f"Email Notification:")
    print(f"  From: {EMAIL_FROM}")
    print(f"  To: {', '.join(recipients)}")
    print(f"  Subject: {subject}")
    print(f"  Body: {body}")

    return {
        "status": "sent",
        "recipients": recipients,
        "subject": subject
    }


@flow(name="pcd-etl", log_prints=True)
def pcd_etl_flow() -> Dict[str, Any]:
    """
    PCD ETL Pipeline - Fan-out/Fan-in pattern.

    Extracts PCD data via HTTP APIs, processes with Kubernetes jobs,
    and sends email notifications on success/failure.
    """
    pipeline_result = {"status": "success", "errors": []}

    try:
        # Step 1: Check PCD SFTP folder
        sftp_result = check_pcd_sftp_folder(PCD_SFTP_JOB_TEMPLATE)

        # Step 2: Check PCD shared folder (depends on SFTP check)
        shared_folder_result = check_pcd_shared_folder(
            PCD_SHARED_FOLDER_JOB_TEMPLATE
        )

        # Step 3: Start PCD Extract Phase 1
        extract_1_result = start_pcd_extract_1()

        # Step 4: Fan-out - Parallel HTTP requests for Phase 1 data
        status_tracker_future = http_request.submit(ENDPOINTS["status_tracker"])
        financial_expense_future = http_request.submit(
            ENDPOINTS["financial_expense"]
        )
        upcc_financial_future = http_request.submit(
            ENDPOINTS["upcc_financial_reporting"]
        )
        chc_financial_future = http_request.submit(
            ENDPOINTS["chc_financial_reporting"]
        )
        pcn_financial_future = http_request.submit(
            ENDPOINTS["pcn_financial_reporting"]
        )
        nppcc_financial_future = http_request.submit(
            ENDPOINTS["nppcc_financial_reporting"]
        )
        fiscal_year_future = http_request.submit(
            ENDPOINTS["fiscal_year_reporting_dates"]
        )
        upcc_pcps_future = http_request.submit(ENDPOINTS["upcc_pcps"])
        chc_pcps_future = http_request.submit(ENDPOINTS["chc_pcps"])
        practitioner_role_future = http_request.submit(
            ENDPOINTS["practitioner_role_mapping"]
        )

        # Wait for all Phase 1 requests to complete (fan-in)
        status_tracker_result = status_tracker_future.result()
        financial_expense_result = financial_expense_future.result()
        upcc_financial_result = upcc_financial_future.result()
        chc_financial_result = chc_financial_future.result()
        pcn_financial_result = pcn_financial_future.result()
        nppcc_financial_result = nppcc_financial_future.result()
        fiscal_year_result = fiscal_year_future.result()
        upcc_pcps_result = upcc_pcps_future.result()
        chc_pcps_result = chc_pcps_future.result()
        practitioner_role_result = practitioner_role_future.result()

        # Step 5: Start PCD Extract Phase 2
        extract_2_result = start_pcd_extract_2()

        # Step 6: Fan-out - Parallel HTTP requests for Phase 2 data
        provincial_risk_future = http_request.submit(
            ENDPOINTS["provincial_risk_tracking"]
        )
        decision_log_future = http_request.submit(ENDPOINTS["decision_log"])
        ha_hierarchy_future = http_request.submit(ENDPOINTS["ha_hierarchy"])
        hr_records_future = http_request.submit(ENDPOINTS["hr_records"])
        upcc_budget_future = http_request.submit(ENDPOINTS["upcc_budget"])
        chc_budget_future = http_request.submit(ENDPOINTS["chc_budget"])
        pcn_budget_future = http_request.submit(ENDPOINTS["pcn_budget"])
        nppcc_budget_future = http_request.submit(ENDPOINTS["nppcc_budget"])

        # Wait for all Phase 2 requests to complete (fan-in)
        provincial_risk_result = provincial_risk_future.result()
        decision_log_result = decision_log_future.result()
        ha_hierarchy_result = ha_hierarchy_future.result()
        hr_records_result = hr_records_future.result()
        upcc_budget_result = upcc_budget_future.result()
        chc_budget_result = chc_budget_future.result()
        pcn_budget_result = pcn_budget_future.result()
        nppcc_budget_result = nppcc_budget_future.result()

        # Step 7: Upload PCD files (fan-in point)
        upload_result = pcd_file_upload(PCD_UPLOAD_JOB_TEMPLATE)

        # Step 8: Send success notification
        notification_result = etl_notification(
            success=True,
            message="PCD ETL pipeline completed successfully"
        )

        pipeline_result["data"] = {
            "sftp_check": sftp_result,
            "shared_folder_check": shared_folder_result,
            "extract_phase_1": extract_1_result,
            "phase1_data": {
                "status_tracker": status_tracker_result,
                "financial_expense": financial_expense_result,
                "upcc_financial": upcc_financial_result,
                "chc_financial": chc_financial_result,
                "pcn_financial": pcn_financial_result,
                "nppcc_financial": nppcc_financial_result,
                "fiscal_year": fiscal_year_result,
                "upcc_pcps": upcc_pcps_result,
                "chc_pcps": chc_pcps_result,
                "practitioner_role": practitioner_role_result
            },
            "extract_phase_2": extract_2_result,
            "phase2_data": {
                "provincial_risk": provincial_risk_result,
                "decision_log": decision_log_result,
                "ha_hierarchy": ha_hierarchy_result,
                "hr_records": hr_records_result,
                "upcc_budget": upcc_budget_result,
                "chc_budget": chc_budget_result,
                "pcn_budget": pcn_budget_result,
                "nppcc_budget": nppcc_budget_result
            },
            "file_upload": upload_result,
            "notification": notification_result
        }

    except Exception as e:
        pipeline_result["status"] = "failure"
        pipeline_result["errors"].append(str(e))

        # Send failure notification
        etl_notification(
            success=False,
            message=f"PCD ETL pipeline failed: {str(e)}"
        )
        raise

    return pipeline_result


if __name__ == "__main__":
    # For deployment scheduling, use:
    # prefect deployment build pcd_etl.py:pcd_etl_flow -n "pcd-etl-scheduled" \
    #     --cron "0 6 * * *" --timezone "America/Vancouver"
    # prefect deployment apply pcd_etl_flow-deployment.yaml
    result = pcd_etl_flow()
    print(f"Pipeline result: {result}")