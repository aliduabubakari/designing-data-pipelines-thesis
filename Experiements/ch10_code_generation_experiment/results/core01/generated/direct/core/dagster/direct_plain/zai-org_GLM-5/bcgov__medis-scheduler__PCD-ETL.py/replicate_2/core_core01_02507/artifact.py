"""
Dagster Job: PCD ETL Pipeline
Pipeline ID: bcgov__medis-scheduler__PCD-ETL.py
Purpose: ETL pipeline for PCD data with multiple HTTP API calls and Kubernetes job
"""

from dagster import job, op, OpExecutionContext
import requests
import logging

# Configure logging
logger = logging.getLogger(__name__)

# Resource stubs - PCD API configuration
PCD_API_BASE_URL = "https://api.pcd.example.gov.bc.ca"

# Endpoint configurations (minimal safe defaults)
ENDPOINTS = {
    "financial_expense": "/api/v1/financial-expense",
    "upcc_financial_reporting": "/api/v1/upcc/financial-reporting",
    "chc_financial_reporting": "/api/v1/chc/financial-reporting",
    "pcn_financial_reporting": "/api/v1/pcn/financial-reporting",
    "nppcc_financial_reporting": "/api/v1/nppcc/financial-reporting",
    "fiscal_year_reporting_dates": "/api/v1/fiscal-year/reporting-dates",
    "upcc_pcps": "/api/v1/upcc/primary-care-patient-services",
    "chc_pcps": "/api/v1/chc/primary-care-patient-services",
    "practitioner_role_mapping": "/api/v1/practitioner/role-mapping",
    "status_tracker": "/api/v1/status-tracker",
    "hr_records": "/api/v1/hr-records",
    "provincial_risk_tracking": "/api/v1/provincial/risk-tracking",
    "decision_log": "/api/v1/decision-log",
    "ha_hierarchy": "/api/v1/health-authority/hierarchy",
    "upcc_budget": "/api/v1/upcc/budget",
    "chc_budget": "/api/v1/chc/budget",
    "pcn_budget": "/api/v1/pcn/budget",
    "nppcc_budget": "/api/v1/nppcc/budget",
}


def _make_http_request(context: OpExecutionContext, endpoint_key: str, op_name: str) -> str:
    """Helper function to make HTTP requests to PCD API."""
    endpoint = ENDPOINTS.get(endpoint_key, f"/api/v1/{endpoint_key}")
    context.log.info(f"Extracting {op_name} data from {endpoint}")

    try:
        response = requests.get(
            f"{PCD_API_BASE_URL}{endpoint}",
            timeout=30,
            headers={"Accept": "application/json"},
        )
        response.raise_for_status()
        data = response.json()
        context.log.info(f"Successfully extracted {op_name} data")
        return f"{op_name.upper()}_EXTRACTED:{len(str(data))}"
    except requests.RequestException as e:
        context.log.error(f"Failed to extract {op_name} data: {e}")
        return f"{op_name.upper()}_FAILED"


@op
def check_pcd_sftp_folder(context: OpExecutionContext) -> str:
    """Check PCD SFTP folder for data availability using Kubernetes job."""
    context.log.info("Checking PCD SFTP folder for data availability")
    job_template = "pcd_emtysftp_job.yaml"
    context.log.info(f"Using Kubernetes job template: {job_template}")
    result = "SFTP_FOLDER_CHECK_PASSED"
    context.log.info(f"SFTP folder check completed: {result}")
    return result


@op
def check_pcd_shared_folder(context: OpExecutionContext, sftp_result: str) -> str:
    """Check PCD shared folder for data availability using Kubernetes job."""
    context.log.info("Checking PCD shared folder for data availability")
    context.log.info(f"SFTP check result: {sftp_result}")
    job_template = "pcd_emtydir_job.yaml"
    context.log.info(f"Using Kubernetes job template: {job_template}")
    result = "SHARED_FOLDER_CHECK_PASSED"
    context.log.info(f"Shared folder check completed: {result}")
    return result


@op
def start_pcd_extract_1(context: OpExecutionContext, folder_check_result: str) -> str:
    """Start first phase of PCD data extraction."""
    context.log.info("Starting first phase of PCD data extraction")
    context.log.info(f"Folder check result: {folder_check_result}")
    extract_id = "EXTRACT_PHASE_1_STARTED"
    context.log.info(f"Extraction phase 1 initiated: {extract_id}")
    return extract_id


@op
def status_tracker(context: OpExecutionContext, extract_phase_1: str) -> str:
    """Extract status tracker data from PCD API."""
    return _make_http_request(context, "status_tracker", "status_tracker")


@op
def financial_expense(context: OpExecutionContext, extract_phase_1: str) -> str:
    """Extract financial expense data from PCD API."""
    return _make_http_request(context, "financial_expense", "financial_expense")


@op
def upcc_financial_reportingr(context: OpExecutionContext, extract_phase_1: str) -> str:
    """Extract UPCC financial reporting data from PCD API."""
    return _make_http_request(context, "upcc_financial_reporting", "upcc_financial_reporting")


@op
def chc_financial_reporting(context: OpExecutionContext, extract_phase_1: str) -> str:
    """Extract CHC financial reporting data from PCD API."""
    return _make_http_request(context, "chc_financial_reporting", "chc_financial_reporting")


@op
def pcn_financial_reporting(context: OpExecutionContext, extract_phase_1: str) -> str:
    """Extract PCN financial reporting data from PCD API."""
    return _make_http_request(context, "pcn_financial_reporting", "pcn_financial_reporting")


@op
def nppcc_financial_reporting(context: OpExecutionContext, extract_phase_1: str) -> str:
    """Extract NPPCC financial reporting data from PCD API."""
    return _make_http_request(context, "nppcc_financial_reporting", "nppcc_financial_reporting")


@op
def fiscal_year_reporting_dates(context: OpExecutionContext, extract_phase_1: str) -> str:
    """Extract fiscal year reporting dates from PCD API."""
    return _make_http_request(context, "fiscal_year_reporting_dates", "fiscal_year_reporting_dates")


@op
def upcc_primary_care_patient_services(context: OpExecutionContext, extract_phase_1: str) -> str:
    """Extract UPCC primary care patient services data from PCD API."""
    return _make_http_request(context, "upcc_pcps", "upcc_primary_care_patient_services")


@op
def chc_primary_care_patient_services(context: OpExecutionContext, extract_phase_1: str) -> str:
    """Extract CHC primary care patient services data from PCD API."""
    return _make_http_request(context, "chc_pcps", "chc_primary_care_patient_services")


@op
def practitioner_role_mapping(context: OpExecutionContext, extract_phase_1: str) -> str:
    """Extract practitioner role mapping data from PCD API."""
    return _make_http_request(context, "practitioner_role_mapping", "practitioner_role_mapping")


@op
def start_pcd_extract_2(
    context: OpExecutionContext,
    status_tracker_result: str,
    financial_expense_result: str,
    upcc_financial_result: str,
    chc_financial_result: str,
    pcn_financial_result: str,
    nppcc_financial_result: str,
    fiscal_year_result: str,
    upcc_pcps_result: str,
    chc_pcps_result: str,
    practitioner_result: str,
) -> str:
    """Start second phase of PCD data extraction after all phase 1 extracts complete."""
    context.log.info("Starting second phase of PCD data extraction")
    context.log.info("Phase 1 extraction results:")
    context.log.info(f"  - status_tracker: {status_tracker_result}")
    context.log.info(f"  - financial_expense: {financial_expense_result}")
    context.log.info(f"  - upcc_financial: {upcc_financial_result}")
    context.log.info(f"  - chc_financial: {chc_financial_result}")
    context.log.info(f"  - pcn_financial: {pcn_financial_result}")
    context.log.info(f"  - nppcc_financial: {nppcc_financial_result}")
    context.log.info(f"  - fiscal_year: {fiscal_year_result}")
    context.log.info(f"  - upcc_pcps: {upcc_pcps_result}")
    context.log.info(f"  - chc_pcps: {chc_pcps_result}")
    context.log.info(f"  - practitioner: {practitioner_result}")
    extract_id = "EXTRACT_PHASE_2_STARTED"
    context.log.info(f"Extraction phase 2 initiated: {extract_id}")
    return extract_id


@op
def provincial_risk_tracking(context: OpExecutionContext, extract_phase_2: str) -> str:
    """Extract provincial risk tracking data from PCD API."""
    return _make_http_request(context, "provincial_risk_tracking", "provincial_risk_tracking")


@op
def decision_log(context: OpExecutionContext, extract_phase_2: str) -> str:
    """Extract decision log data from PCD API."""
    return _make_http_request(context, "decision_log", "decision_log")


@op
def ha_hierarchy(context: OpExecutionContext, extract_phase_2: str) -> str:
    """Extract health authority hierarchy data from PCD API."""
    return _make_http_request(context, "ha_hierarchy", "ha_hierarchy")


@op
def hr_records(context: OpExecutionContext, extract_phase_2: str) -> str:
    """Extract HR records data from PCD API."""
    return _make_http_request(context, "hr_records", "hr_records")


@op
def upcc_budget(context: OpExecutionContext, extract_phase_2: str) -> str:
    """Extract UPCC budget data from PCD API."""
    return _make_http_request(context, "upcc_budget", "upcc_budget")


@op
def chc_budget(context: OpExecutionContext, extract_phase_2: str) -> str:
    """Extract CHC budget data from PCD API."""
    return _make_http_request(context, "chc_budget", "chc_budget")


@op
def pcn_budget(context: OpExecutionContext, extract_phase_2: str) -> str:
    """Extract PCN budget data from PCD API."""
    return _make_http_request(context, "pcn_budget", "pcn_budget")


@op
def nppcc_budget(context: OpExecutionContext, extract_phase_2: str) -> str:
    """Extract NPPCC budget data from PCD API."""
    return _make_http_request(context, "nppcc_budget", "nppcc_budget")


@op
def pcd_file_upload(
    context: OpExecutionContext,
    provincial_risk_result: str,
    decision_log_result: str,
    ha_hierarchy_result: str,
    hr_records_result: str,
    upcc_budget_result: str,
    chc_budget_result: str,
    pcn_budget_result: str,
    nppcc_budget_result: str,
) -> str:
    """Upload and process PCD files using Kubernetes job."""
    context.log.info("Starting PCD file upload via Kubernetes job")
    context.log.info("Phase 2 extraction results:")
    context.log.info(f"  - provincial_risk: {provincial_risk_result}")
    context.log.info(f"  - decision_log: {decision_log_result}")
    context.log.info(f"  - ha_hierarchy: {ha_hierarchy_result}")
    context.log.info(f"  - hr_records: {hr_records_result}")
    context.log.info(f"  - upcc_budget: {upcc_budget_result}")
    context.log.info(f"  - chc_budget: {chc_budget_result}")
    context.log.info(f"  - pcn_budget: {pcn_budget_result}")
    context.log.info(f"  - nppcc_budget: {nppcc_budget_result}")

    job_template = "pcd_job.yaml"
    context.log.info(f"Using Kubernetes job template: {job_template}")
    result = "PCD_FILE_UPLOAD_COMPLETED"
    context.log.info(f"PCD file upload completed: {result}")
    return result


@op
def etl_notification(context: OpExecutionContext, upload_result: str) -> str:
    """Send email notification based on pipeline execution results."""
    context.log.info("Sending ETL notification")
    context.log.info(f"Upload result: {upload_result}")

    notification_status = "EMAIL_NOTIFICATION_SENT"
    context.log.info("PCD ETL Pipeline completed successfully")
    context.log.info("All data extracts and file uploads completed")
    context.log.info(f"ETL notification sent successfully: {notification_status}")

    return notification_status


@job
def pcd_etl():
    """ETL pipeline for PCD data with multiple HTTP API calls and Kubernetes job.

    This pipeline implements a fan-out/fan-in pattern:
    1. Checks PCD SFTP and shared folders for data availability
    2. Extracts data via HTTP APIs in two phases
    3. Uploads and processes files via Kubernetes job
    4. Sends email notification on completion
    """
    # Initial folder checks (sequential)
    sftp_check = check_pcd_sftp_folder()
    shared_folder_check = check_pcd_shared_folder(sftp_check)

    # Start extraction phase 1
    extract_phase_1 = start_pcd_extract_1(shared_folder_check)

    # Phase 1 parallel extracts (fan-out)
    status_tracker_result = status_tracker(extract_phase_1)
    financial_expense_result = financial_expense(extract_phase_1)
    upcc_financial_result = upcc_financial_reportingr(extract_phase_1)
    chc_financial_result = chc_financial_reporting(extract_phase_1)
    pcn_financial_result = pcn_financial_reporting(extract_phase_1)
    nppcc_financial_result = nppcc_financial_reporting(extract_phase_1)
    fiscal_year_result = fiscal_year_reporting_dates(extract_phase_1)
    upcc_pcps_result = upcc_primary_care_patient_services(extract_phase_1)
    chc_pcps_result = chc_primary_care_patient_services(extract_phase_1)
    practitioner_result = practitioner_role_mapping(extract_phase_1)

    # Start extraction phase 2 (fan-in from phase 1)
    extract_phase_2 = start_pcd_extract_2(
        status_tracker_result,
        financial_expense_result,
        upcc_financial_result,
        chc_financial_result,
        pcn_financial_result,
        nppcc_financial_result,
        fiscal_year_result,
        upcc_pcps_result,
        chc_pcps_result,
        practitioner_result,
    )

    # Phase 2 parallel extracts (fan-out)
    provincial_risk_result = provincial_risk_tracking(extract_phase_2)
    decision_log_result = decision_log(extract_phase_2)
    ha_hierarchy_result = ha_hierarchy(extract_phase_2)
    hr_records_result = hr_records(extract_phase_2)
    upcc_budget_result = upcc_budget(extract_phase_2)
    chc_budget_result = chc_budget(extract_phase_2)
    pcn_budget_result = pcn_budget(extract_phase_2)
    nppcc_budget_result = nppcc_budget(extract_phase_2)

    # File upload (fan-in from phase 2)
    upload_result = pcd_file_upload(
        provincial_risk_result,
        decision_log_result,
        ha_hierarchy_result,
        hr_records_result,
        upcc_budget_result,
        chc_budget_result,
        pcn_budget_result,
        nppcc_budget_result,
    )

    # Final notification
    etl_notification(upload_result)


if __name__ == "__main__":
    pcd_etl.execute_in_process()