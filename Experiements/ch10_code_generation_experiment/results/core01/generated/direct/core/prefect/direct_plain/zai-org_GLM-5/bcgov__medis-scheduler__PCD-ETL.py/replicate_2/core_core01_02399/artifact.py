"""
PCD ETL Pipeline - Prefect 2.x Flow
Pipeline ID: bcgov__medis-scheduler__PCD-ETL.py
Purpose: ETL pipeline for PCD data with multiple HTTP API calls and Kubernetes job
"""

import subprocess
from typing import Dict, Any, List

import requests
from prefect import flow, task, get_run_logger


# Configuration - Default values (can be overridden via environment or Prefect variables)
DEFAULT_CONFIG = {
    # Kubernetes job templates
    "pcd_emtysftp_job": "jobs/check-sftp.yaml",
    "pcd_emtydir_job": "jobs/check-shared-folder.yaml",
    "pcd_job": "jobs/pcd-file-upload.yaml",
    # HTTP API endpoints
    "pcd_financial_expense_url": "https://api.pcd.example.com/financial-expense",
    "pcd_upcc_financial_reporting_url": "https://api.pcd.example.com/upcc-financial-reporting",
    "pcd_chc_financial_reporting_url": "https://api.pcd.example.com/chc-financial-reporting",
    "pcd_pcn_financial_reporting_url": "https://api.pcd.example.com/pcn-financial-reporting",
    "pcd_nppcc_financial_reporting_url": "https://api.pcd.example.com/nppcc-financial-reporting",
    "pcd_fiscal_year_reporting_dates_url": "https://api.pcd.example.com/fiscal-year-reporting-dates",
    "pcd_upcc_pcps_url": "https://api.pcd.example.com/upcc-primary-care-patient-services",
    "pcd_chc_pcps_url": "https://api.pcd.example.com/chc-primary-care-patient-services",
    "pcd_practitioner_role_mapping_url": "https://api.pcd.example.com/practitioner-role-mapping",
    "pcd_status_tracker_url": "https://api.pcd.example.com/status-tracker",
    "pcd_hr_records_url": "https://api.pcd.example.com/hr-records",
    "pcd_provincial_risk_tracking_url": "https://api.pcd.example.com/provincial-risk-tracking",
    "pcd_decision_log_url": "https://api.pcd.example.com/decision-log",
    "pcd_ha_hierarchy_url": "https://api.pcd.example.com/ha-hierarchy",
    "pcd_upcc_budget_url": "https://api.pcd.example.com/upcc-budget",
    "pcd_chc_budget_url": "https://api.pcd.example.com/chc-budget",
    "pcd_pcn_budget_url": "https://api.pcd.example.com/pcn-budget",
    "pcd_nppcc_budget_url": "https://api.pcd.example.com/nppcc-budget",
    # Email notification settings
    "notification_email": "pcd-etl-notifications@example.com",
}


@task(retries=3, retry_delay_seconds=60)
def check_pcd_sftp_folder(job_template_file: str) -> Dict[str, Any]:
    """
    Check PCD SFTP folder for data availability using Kubernetes job.

    Args:
        job_template_file: Path to the Kubernetes job template file

    Returns:
        Dict with job execution results
    """
    logger = get_run_logger()
    logger.info("Checking PCD SFTP folder for data availability")

    try:
        result = subprocess.run(
            ["kubectl", "apply", "-f", job_template_file],
            capture_output=True,
            text=True,
            check=True
        )
        logger.info(f"Kubernetes job applied: {result.stdout}")

        subprocess.run(
            ["kubectl", "wait", "--for=condition=complete", "job/check-pcd-sftp",
             "--timeout=600s"],
            capture_output=True,
            text=True,
            check=True
        )
        logger.info("SFTP folder check completed successfully")

        return {"status": "success", "output": result.stdout}
    except subprocess.CalledProcessError as e:
        logger.error(f"SFTP folder check failed: {e.stderr}")
        raise


@task(retries=3, retry_delay_seconds=60)
def check_pcd_shared_folder(job_template_file: str) -> Dict[str, Any]:
    """
    Check PCD shared folder for data availability using Kubernetes job.

    Args:
        job_template_file: Path to the Kubernetes job template file

    Returns:
        Dict with job execution results
    """
    logger = get_run_logger()
    logger.info("Checking PCD shared folder for data availability")

    try:
        result = subprocess.run(
            ["kubectl", "apply", "-f", job_template_file],
            capture_output=True,
            text=True,
            check=True
        )
        logger.info(f"Kubernetes job applied: {result.stdout}")

        subprocess.run(
            ["kubectl", "wait", "--for=condition=complete", "job/check-pcd-shared-folder",
             "--timeout=600s"],
            capture_output=True,
            text=True,
            check=True
        )
        logger.info("Shared folder check completed successfully")

        return {"status": "success", "output": result.stdout}
    except subprocess.CalledProcessError as e:
        logger.error(f"Shared folder check failed: {e.stderr}")
        raise


@task
def start_pcd_extract_1() -> Dict[str, Any]:
    """
    Mark the start of first phase of PCD data extraction.
    Acts as a synchronization gate for fan-out pattern.

    Returns:
        Dict with phase start info
    """
    logger = get_run_logger()
    logger.info("Starting PCD Extract Phase 1 - initiating parallel data extraction")
    return {"phase": 1, "status": "started", "message": "Phase 1 extraction started"}


@task
def start_pcd_extract_2() -> Dict[str, Any]:
    """
    Mark the start of second phase of PCD data extraction.
    Acts as a synchronization gate for fan-in/fan-out pattern.

    Returns:
        Dict with phase start info
    """
    logger = get_run_logger()
    logger.info("Starting PCD Extract Phase 2 - initiating parallel data extraction")
    return {"phase": 2, "status": "started", "message": "Phase 2 extraction started"}


@task(retries=3, retry_delay_seconds=30)
def extract_financial_expense(endpoint: str) -> Dict[str, Any]:
    """Extract financial expense data from PCD API."""
    logger = get_run_logger()
    logger.info(f"Extracting financial expense data from: {endpoint}")

    response = requests.get(endpoint, timeout=300, headers={"Accept": "application/json"})
    response.raise_for_status()

    return {"status": "success", "endpoint": endpoint, "data": response.json()}


@task(retries=3, retry_delay_seconds=30)
def extract_upcc_financial_reporting(endpoint: str) -> Dict[str, Any]:
    """Extract UPCC financial reporting data from PCD API."""
    logger = get_run_logger()
    logger.info(f"Extracting UPCC financial reporting data from: {endpoint}")

    response = requests.get(endpoint, timeout=300, headers={"Accept": "application/json"})
    response.raise_for_status()

    return {"status": "success", "endpoint": endpoint, "data": response.json()}


@task(retries=3, retry_delay_seconds=30)
def extract_chc_financial_reporting(endpoint: str) -> Dict[str, Any]:
    """Extract CHC financial reporting data from PCD API."""
    logger = get_run_logger()
    logger.info(f"Extracting CHC financial reporting data from: {endpoint}")

    response = requests.get(endpoint, timeout=300, headers={"Accept": "application/json"})
    response.raise_for_status()

    return {"status": "success", "endpoint": endpoint, "data": response.json()}


@task(retries=3, retry_delay_seconds=30)
def extract_pcn_financial_reporting(endpoint: str) -> Dict[str, Any]:
    """Extract PCN financial reporting data from PCD API."""
    logger = get_run_logger()
    logger.info(f"Extracting PCN financial reporting data from: {endpoint}")

    response = requests.get(endpoint, timeout=300, headers={"Accept": "application/json"})
    response.raise_for_status()

    return {"status": "success", "endpoint": endpoint, "data": response.json()}


@task(retries=3, retry_delay_seconds=30)
def extract_nppcc_financial_reporting(endpoint: str) -> Dict[str, Any]:
    """Extract NPPCC financial reporting data from PCD API."""
    logger = get_run_logger()
    logger.info(f"Extracting NPPCC financial reporting data from: {endpoint}")

    response = requests.get(endpoint, timeout=300, headers={"Accept": "application/json"})
    response.raise_for_status()

    return {"status": "success", "endpoint": endpoint, "data": response.json()}


@task(retries=3, retry_delay_seconds=30)
def extract_fiscal_year_reporting_dates(endpoint: str) -> Dict[str, Any]:
    """Extract fiscal year reporting dates from PCD API."""
    logger = get_run_logger()
    logger.info(f"Extracting fiscal year reporting dates from: {endpoint}")

    response = requests.get(endpoint, timeout=300, headers={"Accept": "application/json"})
    response.raise_for_status()

    return {"status": "success", "endpoint": endpoint, "data": response.json()}


@task(retries=3, retry_delay_seconds=30)
def extract_upcc_primary_care_patient_services(endpoint: str) -> Dict[str, Any]:
    """Extract UPCC primary care patient services data from PCD API."""
    logger = get_run_logger()
    logger.info(f"Extracting UPCC primary care patient services from: {endpoint}")

    response = requests.get(endpoint, timeout=300, headers={"Accept": "application/json"})
    response.raise_for_status()

    return {"status": "success", "endpoint": endpoint, "data": response.json()}


@task(retries=3, retry_delay_seconds=30)
def extract_chc_primary_care_patient_services(endpoint: str) -> Dict[str, Any]:
    """Extract CHC primary care patient services data from PCD API."""
    logger = get_run_logger()
    logger.info(f"Extracting CHC primary care patient services from: {endpoint}")

    response = requests.get(endpoint, timeout=300, headers={"Accept": "application/json"})
    response.raise_for_status()

    return {"status": "success", "endpoint": endpoint, "data": response.json()}


@task(retries=3, retry_delay_seconds=30)
def extract_practitioner_role_mapping(endpoint: str) -> Dict[str, Any]:
    """Extract practitioner role mapping data from PCD API."""
    logger = get_run_logger()
    logger.info(f"Extracting practitioner role mapping from: {endpoint}")

    response = requests.get(endpoint, timeout=300, headers={"Accept": "application/json"})
    response.raise_for_status()

    return {"status": "success", "endpoint": endpoint, "data": response.json()}


@task(retries=3, retry_delay_seconds=30)
def extract_status_tracker(endpoint: str) -> Dict[str, Any]:
    """Extract status tracker data from PCD API."""
    logger = get_run_logger()
    logger.info(f"Extracting status tracker data from: {endpoint}")

    response = requests.get(endpoint, timeout=300, headers={"Accept": "application/json"})
    response.raise_for_status()

    return {"status": "success", "endpoint": endpoint, "data": response.json()}


@task(retries=3, retry_delay_seconds=30)
def extract_provincial_risk_tracking(endpoint: str) -> Dict[str, Any]:
    """Extract provincial risk tracking data from PCD API."""
    logger = get_run_logger()
    logger.info(f"Extracting provincial risk tracking from: {endpoint}")

    response = requests.get(endpoint, timeout=300, headers={"Accept": "application/json"})
    response.raise_for_status()

    return {"status": "success", "endpoint": endpoint, "data": response.json()}


@task(retries=3, retry_delay_seconds=30)
def extract_decision_log(endpoint: str) -> Dict[str, Any]:
    """Extract decision log data from PCD API."""
    logger = get_run_logger()
    logger.info(f"Extracting decision log from: {endpoint}")

    response = requests.get(endpoint, timeout=300, headers={"Accept": "application/json"})
    response.raise_for_status()

    return {"status": "success", "endpoint": endpoint, "data": response.json()}


@task(retries=3, retry_delay_seconds=30)
def extract_ha_hierarchy(endpoint: str) -> Dict[str, Any]:
    """Extract health authority hierarchy data from PCD API."""
    logger = get_run_logger()
    logger.info(f"Extracting HA hierarchy from: {endpoint}")

    response = requests.get(endpoint, timeout=300, headers={"Accept": "application/json"})
    response.raise_for_status()

    return {"status": "success", "endpoint": endpoint, "data": response.json()}


@task(retries=3, retry_delay_seconds=30)
def extract_hr_records(endpoint: str) -> Dict[str, Any]:
    """Extract HR records data from PCD API."""
    logger = get_run_logger()
    logger.info(f"Extracting HR records from: {endpoint}")

    response = requests.get(endpoint, timeout=300, headers={"Accept": "application/json"})
    response.raise_for_status()

    return {"status": "success", "endpoint": endpoint, "data": response.json()}


@task(retries=3, retry_delay_seconds=30)
def extract_upcc_budget(endpoint: str) -> Dict[str, Any]:
    """Extract UPCC budget data from PCD API."""
    logger = get_run_logger()
    logger.info(f"Extracting UPCC budget from: {endpoint}")

    response = requests.get(endpoint, timeout=300, headers={"Accept": "application/json"})
    response.raise_for_status()

    return {"status": "success", "endpoint": endpoint, "data": response.json()}


@task(retries=3, retry_delay_seconds=30)
def extract_chc_budget(endpoint: str) -> Dict[str, Any]:
    """Extract CHC budget data from PCD API."""
    logger = get_run_logger()
    logger.info(f"Extracting CHC budget from: {endpoint}")

    response = requests.get(endpoint, timeout=300, headers={"Accept": "application/json"})
    response.raise_for_status()

    return {"status": "success", "endpoint": endpoint, "data": response.json()}


@task(retries=3, retry_delay_seconds=30)
def extract_pcn_budget(endpoint: str) -> Dict[str, Any]:
    """Extract PCN budget data from PCD API."""
    logger = get_run_logger()
    logger.info(f"Extracting PCN budget from: {endpoint}")

    response = requests.get(endpoint, timeout=300, headers={"Accept": "application/json"})
    response.raise_for_status()

    return {"status": "success", "endpoint": endpoint, "data": response.json()}


@task(retries=3, retry_delay_seconds=30)
def extract_nppcc_budget(endpoint: str) -> Dict[str, Any]:
    """Extract NPPCC budget data from PCD API."""
    logger = get_run_logger()
    logger.info(f"Extracting NPPCC budget from: {endpoint}")

    response = requests.get(endpoint, timeout=300, headers={"Accept": "application/json"})
    response.raise_for_status()

    return {"status": "success", "endpoint": endpoint, "data": response.json()}


@task(retries=2, retry_delay_seconds=60)
def pcd_file_upload(job_template_file: str) -> Dict[str, Any]:
    """
    Upload and process PCD files using Kubernetes job.

    Args:
        job_template_file: Path to the Kubernetes job template file

    Returns:
        Dict with job execution results
    """
    logger = get_run_logger()
    logger.info("Starting PCD file upload via Kubernetes job")

    try:
        result = subprocess.run(
            ["kubectl", "apply", "-f", job_template_file],
            capture_output=True,
            text=True,
            check=True
        )
        logger.info(f"Kubernetes job applied: {result.stdout}")

        subprocess.run(
            ["kubectl", "wait", "--for=condition=complete", "job/pcd-file-upload",
             "--timeout=900s"],
            capture_output=True,
            text=True,
            check=True
        )
        logger.info("PCD file upload completed successfully")

        return {"status": "success", "output": result.stdout}
    except subprocess.CalledProcessError as e:
        logger.error(f"PCD file upload failed: {e.stderr}")
        raise


@task
def etl_notification(
    subject: str,
    message: str,
    recipients: List[str],
    status: str = "success"
) -> Dict[str, Any]:
    """
    Send email notification about pipeline execution results.

    Args:
        subject: Email subject
        message: Email body message
        recipients: List of email recipients
        status: Pipeline status (success/failure)

    Returns:
        Dict with notification results
    """
    logger = get_run_logger()
    logger.info(f"Sending ETL notification - Status: {status}")
    logger.info(f"Subject: {subject}")
    logger.info(f"Recipients: {', '.join(recipients)}")
    logger.info(f"Message: {message}")

    # In production, integrate with actual email service (SMTP, SendGrid, AWS SES, etc.)
    return {
        "status": "sent",
        "subject": subject,
        "recipients": recipients,
        "message": message,
        "pipeline_status": status
    }


@flow(name="pcd-etl")
def pcd_etl_flow(
    config: Dict[str, str] = None,
    notification_email: str = None
) -> Dict[str, Any]:
    """
    PCD ETL Pipeline - Fan-out/Fan-in pattern with HTTP API calls and Kubernetes jobs.

    Pipeline extracts PCD data via HTTP APIs, processes with Kubernetes job,
    and sends email notifications on success/failure.

    Args:
        config: Optional configuration overrides
        notification_email: Optional notification email override

    Returns:
        Dict with pipeline execution results
    """
    logger = get_run_logger()
    logger.info("Starting PCD ETL Pipeline")

    # Merge default config with any overrides
    pipeline_config = {**DEFAULT_CONFIG, **(config or {})}
    if notification_email:
        pipeline_config["notification_email"] = notification_email

    try:
        # Phase 0: Check folders (sequential)
        logger.info("Phase 0: Checking SFTP and shared folders")

        sftp_result = check_pcd_sftp_folder(
            job_template_file=pipeline_config["pcd_emtysftp_job"]
        )

        shared_folder_result = check_pcd_shared_folder(
            job_template_file=pipeline_config["pcd_emtydir_job"]
        )

        # Phase 1: First extraction phase (fan-out)
        logger.info("Phase 1: Starting first extraction phase")
        extract_1_start = start_pcd_extract_1()

        # Fan out: Submit all Phase 1 HTTP requests in parallel
        status_tracker_future = extract_status_tracker.submit(
            endpoint=pipeline_config["pcd_status_tracker_url"]
        )
        financial_expense_future = extract_financial_expense.submit(
            endpoint=pipeline_config["pcd_financial_expense_url"]
        )
        upcc_financial_future = extract_upcc_financial_reporting.submit(
            endpoint=pipeline_config["pcd_upcc_financial_reporting_url"]
        )
        chc_financial_future = extract_chc_financial_reporting.submit(
            endpoint=pipeline_config["pcd_chc_financial_reporting_url"]
        )
        pcn_financial_future = extract_pcn_financial_reporting.submit(
            endpoint=pipeline_config["pcd_pcn_financial_reporting_url"]
        )
        nppcc_financial_future = extract_nppcc_financial_reporting.submit(
            endpoint=pipeline_config["pcd_nppcc_financial_reporting_url"]
        )
        fiscal_year_future = extract_fiscal_year_reporting_dates.submit(
            endpoint=pipeline_config["pcd_fiscal_year_reporting_dates_url"]
        )
        upcc_pcps_future = extract_upcc_primary_care_patient_services.submit(
            endpoint=pipeline_config["pcd_upcc_pcps_url"]
        )
        chc_pcps_future = extract_chc_primary_care_patient_services.submit(
            endpoint=pipeline_config["pcd_chc_pcps_url"]
        )
        practitioner_role_future = extract_practitioner_role_mapping.submit(
            endpoint=pipeline_config["pcd_practitioner_role_mapping_url"]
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

        logger.info("Phase 1: All extraction tasks completed")

        # Phase 2: Second extraction phase (fan-out)
        logger.info("Phase 2: Starting second extraction phase")
        extract_2_start = start_pcd_extract_2()

        # Fan out: Submit all Phase 2 HTTP requests in parallel
        provincial_risk_future = extract_provincial_risk_tracking.submit(
            endpoint=pipeline_config["pcd_provincial_risk_tracking_url"]
        )
        decision_log_future = extract_decision_log.submit(
            endpoint=pipeline_config["pcd_decision_log_url"]
        )
        ha_hierarchy_future = extract_ha_hierarchy.submit(
            endpoint=pipeline_config["pcd_ha_hierarchy_url"]
        )
        hr_records_future = extract_hr_records.submit(
            endpoint=pipeline_config["pcd_hr_records_url"]
        )
        upcc_budget_future = extract_upcc_budget.submit(
            endpoint=pipeline_config["pcd_upcc_budget_url"]
        )
        chc_budget_future = extract_chc_budget.submit(
            endpoint=pipeline_config["pcd_chc_budget_url"]
        )
        pcn_budget_future = extract_pcn_budget.submit(
            endpoint=pipeline_config["pcd_pcn_budget_url"]
        )
        nppcc_budget_future = extract_nppcc_budget.submit(
            endpoint=pipeline_config["pcd_nppcc_budget_url"]
        )

        # Wait for all Phase 2 requests to complete (fan-in)
        provincial_risk_result = provincial_risk_future.result()
        decision_log_result = decision_log_future.result()
        ha_hierarchy_result = ha_hierarchy_future.result()
        hr_records_result = hr_records_future.result()
        upcc_budget_result = upcc_budget_future.result()
        chc_budget_result = chc_budget_future.result()
        pcn_budget_result = pcn_budget_future.result()
        nppcc_budget_result = nppcc_budget_future.result()

        logger.info("Phase 2: All extraction tasks completed")

        # Phase 3: File upload via Kubernetes
        logger.info("Phase 3: Uploading PCD files")
        file_upload_result = pcd_file_upload(
            job_template_file=pipeline_config["pcd_job"]
        )

        # Send success notification
        notification_result = etl_notification(
            subject="PCD ETL Pipeline Completed Successfully",
            message="All PCD data extraction and processing completed successfully.",
            recipients=[pipeline_config["notification_email"]],
            status="success"
        )

        logger.info("PCD ETL Pipeline completed successfully")

        return {
            "status": "success",
            "sftp_check": sftp_result,
            "shared_folder_check": shared_folder_result,
            "phase_1_results": {
                "status_tracker": status_tracker_result,
                "financial_expense": financial_expense_result,
                "upcc_financial": upcc_financial_result,
                "chc_financial": chc_financial_result,
                "pcn_financial": pcn_financial_result,
                "nppcc_financial": nppcc_financial_result,
                "fiscal_year": fiscal_year_result,
                "upcc_pcps": upcc_pcps_result,
                "chc_pcps": chc_pcps_result,
                "practitioner_role": practitioner_role_result,
            },
            "phase_2_results": {
                "provincial_risk": provincial_risk_result,
                "decision_log": decision_log_result,
                "ha_hierarchy": ha_hierarchy_result,
                "hr_records": hr_records_result,
                "upcc_budget": upcc_budget_result,
                "chc_budget": chc_budget_result,
                "pcn_budget": pcn_budget_result,
                "nppcc_budget": nppcc_budget_result,
            },
            "file_upload": file_upload_result,
            "notification": notification_result
        }

    except Exception as e:
        logger.error(f"PCD ETL Pipeline failed: {str(e)}")

        # Send failure notification
        etl_notification(
            subject="PCD ETL Pipeline Failed",
            message=f"Pipeline execution failed with error: {str(e)}",
            recipients=[pipeline_config["notification_email"]],
            status="failure"
        )

        raise


if __name__ == "__main__":
    # Local execution entry point
    # For deployment scheduling, use:
    # prefect deployment build pcd_etl_flow:pcd_etl_flow -n "pcd-etl-daily" \
    #     --cron "0 6 * * *" --timezone "America/Vancouver"
    # prefect deployment apply pcd_etl_flow-deployment.yaml
    result = pcd_etl_flow()
    print(f"Pipeline result: {result['status']}")