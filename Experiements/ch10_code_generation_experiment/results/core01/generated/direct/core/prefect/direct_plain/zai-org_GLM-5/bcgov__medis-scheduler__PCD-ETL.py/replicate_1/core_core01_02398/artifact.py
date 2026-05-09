"""
PCD ETL Pipeline - Prefect 2.x Flow
Pipeline ID: bcgov__medis-scheduler__PCD-ETL.py
Purpose: ETL pipeline for PCD data with multiple HTTP API calls and Kubernetes job
"""

import os
import subprocess
from typing import Any, Dict, List

import requests
from prefect import flow, task

# Configuration - typically from environment variables or Prefect variables
PCD_API_BASE_URL = os.getenv("PCD_API_BASE_URL", "https://api.pcd.example.gov.bc.ca")
PCD_SFTP_JOB_TEMPLATE = os.getenv("PCD_SFTP_JOB_TEMPLATE", "/templates/pcd-emtysftp-job.yaml")
PCD_SHARED_DIR_JOB_TEMPLATE = os.getenv("PCD_SHARED_DIR_JOB_TEMPLATE", "/templates/pcd-emtydir-job.yaml")
PCD_UPLOAD_JOB_TEMPLATE = os.getenv("PCD_UPLOAD_JOB_TEMPLATE", "/templates/pcd-job.yaml")
EMAIL_RECIPIENTS = os.getenv("EMAIL_RECIPIENTS", "data-team@gov.bc.ca")
KUBECTL_CONTEXT = os.getenv("KUBECTL_CONTEXT", "pcd-cluster")


@task(retries=3, retry_delay_seconds=60)
def check_pcd_sftp_folder(job_template_file: str) -> Dict[str, Any]:
    """Check PCD SFTP folder for data availability using Kubernetes job."""
    try:
        cmd = ["kubectl", "--context", KUBECTL_CONTEXT, "apply", "-f", job_template_file]
        result = subprocess.run(cmd, capture_output=True, text=True, check=True, timeout=300)
        return {
            "status": "success",
            "output": result.stdout,
            "job_template": job_template_file
        }
    except subprocess.CalledProcessError as e:
        raise RuntimeError(f"Failed to check PCD SFTP folder: {e.stderr}")
    except subprocess.TimeoutExpired:
        raise RuntimeError("Kubernetes job timed out while checking SFTP folder")


@task(retries=3, retry_delay_seconds=60)
def check_pcd_shared_folder(job_template_file: str) -> Dict[str, Any]:
    """Check PCD shared folder for data availability using Kubernetes job."""
    try:
        cmd = ["kubectl", "--context", KUBECTL_CONTEXT, "apply", "-f", job_template_file]
        result = subprocess.run(cmd, capture_output=True, text=True, check=True, timeout=300)
        return {
            "status": "success",
            "output": result.stdout,
            "job_template": job_template_file
        }
    except subprocess.CalledProcessError as e:
        raise RuntimeError(f"Failed to check PCD shared folder: {e.stderr}")
    except subprocess.TimeoutExpired:
        raise RuntimeError("Kubernetes job timed out while checking shared folder")


@task
def start_pcd_extract_1() -> Dict[str, Any]:
    """Start first phase of PCD data extraction - control gate task."""
    return {"status": "started", "phase": 1, "message": "Phase 1 extraction initiated"}


@task
def start_pcd_extract_2() -> Dict[str, Any]:
    """Start second phase of PCD data extraction - control gate task."""
    return {"status": "started", "phase": 2, "message": "Phase 2 extraction initiated"}


@task(retries=3, retry_delay_seconds=30)
def make_http_request(endpoint: str, name: str) -> Dict[str, Any]:
    """Generic HTTP request task for PCD API endpoints."""
    url = endpoint if endpoint.startswith("http") else f"{PCD_API_BASE_URL}{endpoint}"
    try:
        response = requests.get(url, timeout=300, headers={"Accept": "application/json"})
        response.raise_for_status()
        content_type = response.headers.get("content-type", "")
        if content_type.startswith("application/json"):
            data = response.json()
        else:
            data = response.text
        return {
            "status": "success",
            "name": name,
            "endpoint": endpoint,
            "data": data,
            "status_code": response.status_code
        }
    except requests.RequestException as e:
        raise RuntimeError(f"HTTP request failed for {name} at {url}: {str(e)}")


@task(retries=3, retry_delay_seconds=60)
def pcd_file_upload(job_template_file: str) -> Dict[str, Any]:
    """Upload and process PCD files using Kubernetes job."""
    try:
        cmd = ["kubectl", "--context", KUBECTL_CONTEXT, "apply", "-f", job_template_file]
        result = subprocess.run(cmd, capture_output=True, text=True, check=True, timeout=600)
        return {
            "status": "success",
            "output": result.stdout,
            "job_template": job_template_file
        }
    except subprocess.CalledProcessError as e:
        raise RuntimeError(f"Failed to upload PCD files: {e.stderr}")
    except subprocess.TimeoutExpired:
        raise RuntimeError("Kubernetes job timed out during file upload")


@task
def etl_notification(success: bool, message: str = "") -> Dict[str, Any]:
    """Send email notification based on pipeline execution results."""
    status = "SUCCESS" if success else "FAILURE"
    subject = f"PCD ETL Pipeline {status}"
    body = f"PCD ETL Pipeline completed with status: {status}\nDetails: {message}"
    
    # Log notification - actual email would require SMTP configuration
    print(f"[NOTIFICATION] Subject: {subject}")
    print(f"[NOTIFICATION] Recipients: {EMAIL_RECIPIENTS}")
    print(f"[NOTIFICATION] Body: {body}")
    
    return {
        "status": "sent",
        "subject": subject,
        "recipients": EMAIL_RECIPIENTS,
        "body": body
    }


@flow(name="pcd-etl")
def pcd_etl_flow() -> Dict[str, Any]:
    """
    ETL pipeline for PCD data with multiple HTTP API calls and Kubernetes job.
    
    Topology: fan_out_fan_in
    Domain: healthcare
    """
    
    # Phase 0: Check folders (sequential)
    sftp_check = check_pcd_sftp_folder.submit(job_template_file=PCD_SFTP_JOB_TEMPLATE)
    sftp_check_result = sftp_check.result()
    
    shared_folder_check = check_pcd_shared_folder.submit(
        job_template_file=PCD_SHARED_DIR_JOB_TEMPLATE,
        wait_for=[sftp_check]
    )
    shared_folder_result = shared_folder_check.result()
    
    # Phase 1: Start first extraction phase
    extract_1 = start_pcd_extract_1.submit(wait_for=[shared_folder_check])
    
    # Phase 1: Fan out - parallel HTTP requests after Start_PCD_Extract_1
    status_tracker = make_http_request.submit(
        endpoint="/api/status-tracker",
        name="Status_Tracker",
        wait_for=[extract_1]
    )
    
    financial_expense = make_http_request.submit(
        endpoint="/api/financial-expense",
        name="Financial_Expense",
        wait_for=[extract_1]
    )
    
    upcc_financial_reporting = make_http_request.submit(
        endpoint="/api/upcc-financial-reporting",
        name="UPCC_Financial_Reportingr",
        wait_for=[extract_1]
    )
    
    chc_financial_reporting = make_http_request.submit(
        endpoint="/api/chc-financial-reporting",
        name="CHC_Financial_reporting",
        wait_for=[extract_1]
    )
    
    pcn_financial_reporting = make_http_request.submit(
        endpoint="/api/pcn-financial-reporting",
        name="PCN_Financial_Reporting",
        wait_for=[extract_1]
    )
    
    nppcc_financial_reporting = make_http_request.submit(
        endpoint="/api/nppcc-financial-reporting",
        name="NPPCC_Financial_Reporting",
        wait_for=[extract_1]
    )
    
    fiscal_year_reporting = make_http_request.submit(
        endpoint="/api/fiscal-year-reporting-dates",
        name="Fiscal_Year_Reporting_Dates",
        wait_for=[extract_1]
    )
    
    upcc_pcps = make_http_request.submit(
        endpoint="/api/upcc-primary-care-patient-services",
        name="UPCC_Primary_Care_Patient_Services",
        wait_for=[extract_1]
    )
    
    chc_pcps = make_http_request.submit(
        endpoint="/api/chc-primary-care-patient-services",
        name="CHC_Primary_Care_Patient_Services",
        wait_for=[extract_1]
    )
    
    practitioner_role = make_http_request.submit(
        endpoint="/api/practitioner-role-mapping",
        name="Practitioner_Role_Mapping",
        wait_for=[extract_1]
    )
    
    # Gather all Phase 1 futures
    phase_1_futures: List = [
        status_tracker,
        financial_expense,
        upcc_financial_reporting,
        chc_financial_reporting,
        pcn_financial_reporting,
        nppcc_financial_reporting,
        fiscal_year_reporting,
        upcc_pcps,
        chc_pcps,
        practitioner_role
    ]
    
    # Wait for all Phase 1 tasks to complete and collect results
    phase_1_results = [future.result() for future in phase_1_futures]
    
    # Phase 2: Start second extraction phase (after all Phase 1 tasks complete)
    extract_2 = start_pcd_extract_2.submit(wait_for=phase_1_futures)
    
    # Phase 2: Fan out - parallel HTTP requests after Start_PCD_Extract_2
    provincial_risk = make_http_request.submit(
        endpoint="/api/provincial-risk-tracking",
        name="Provincial_Risk_Tracking",
        wait_for=[extract_2]
    )
    
    decision_log = make_http_request.submit(
        endpoint="/api/decision-log",
        name="Decision_Log",
        wait_for=[extract_2]
    )
    
    ha_hierarchy = make_http_request.submit(
        endpoint="/api/ha-hierarchy",
        name="HA_Hierarchy",
        wait_for=[extract_2]
    )
    
    hr_records = make_http_request.submit(
        endpoint="/api/hr-records",
        name="HR_Records",
        wait_for=[extract_2]
    )
    
    upcc_budget = make_http_request.submit(
        endpoint="/api/upcc-budget",
        name="UPCC_Budget",
        wait_for=[extract_2]
    )
    
    chc_budget = make_http_request.submit(
        endpoint="/api/chc-budget",
        name="CHC_Budget",
        wait_for=[extract_2]
    )
    
    pcn_budget = make_http_request.submit(
        endpoint="/api/pcn-budget",
        name="PCN_Budget",
        wait_for=[extract_2]
    )
    
    nppcc_budget = make_http_request.submit(
        endpoint="/api/nppcc-budget",
        name="NPPCC_Budget",
        wait_for=[extract_2]
    )
    
    # Gather all Phase 2 futures
    phase_2_futures: List = [
        provincial_risk,
        decision_log,
        ha_hierarchy,
        hr_records,
        upcc_budget,
        chc_budget,
        pcn_budget,
        nppcc_budget
    ]
    
    # Wait for all Phase 2 tasks to complete and collect results
    phase_2_results = [future.result() for future in phase_2_futures]
    
    # Upload files (after all Phase 2 tasks complete)
    upload_result = pcd_file_upload.submit(
        job_template_file=PCD_UPLOAD_JOB_TEMPLATE,
        wait_for=phase_2_futures
    )
    upload_data = upload_result.result()
    
    # Send notification
    notification = etl_notification.submit(
        success=True,
        message=f"Phase 1: {len(phase_1_results)} endpoints processed. "
                f"Phase 2: {len(phase_2_results)} endpoints processed.",
        wait_for=[upload_result]
    )
    
    return {
        "sftp_check": sftp_check_result,
        "shared_folder_check": shared_folder_result,
        "phase_1_results": phase_1_results,
        "phase_2_results": phase_2_results,
        "upload": upload_data,
        "notification": notification.result()
    }


if __name__ == "__main__":
    # For deployment scheduling, use:
    # prefect deployment build pcd_etl_flow:pcd_etl_flow --cron "0 2 * * *" --apply
    # This schedules the flow to run daily at 2 AM UTC starting from 2021-01-01
    result = pcd_etl_flow()
    print(f"Pipeline completed successfully: {len(result['phase_1_results']) + len(result['phase_2_results'])} endpoints processed")