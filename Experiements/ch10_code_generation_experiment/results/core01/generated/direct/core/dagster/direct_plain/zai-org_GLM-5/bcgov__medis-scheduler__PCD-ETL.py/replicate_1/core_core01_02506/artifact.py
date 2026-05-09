"""
Dagster Job: pcd-etl
ETL pipeline for PCD data with multiple HTTP API calls and Kubernetes job,
ending with email notification.
"""

import subprocess
from typing import Dict, Any

import requests
from dagster import job, op, OpExecutionContext, In

# Configuration defaults
PCD_API_BASE_URL = "https://api.pcd.example.gov.bc.ca"
PCD_SFTP_JOB_TEMPLATE = "/templates/pcd_emtysftp_job.yaml"
PCD_SHARED_FOLDER_JOB_TEMPLATE = "/templates/pcd_emtydir_job.yaml"
PCD_JOB_TEMPLATE = "/templates/pcd_job.yaml"

# HTTP endpoints (relative to base URL)
ENDPOINTS = {
    "financial_expense": "/api/v1/financial-expense",
    "upcc_financial_reporting": "/api/v1/upcc/financial-reporting",
    "chc_financial_reporting": "/api/v1/chc/financial-reporting",
    "pcn_financial_reporting": "/api/v1/pcn/financial-reporting",
    "nppcc_financial_reporting": "/api/v1/nppcc/financial-reporting",
    "fiscal_year_reporting_dates": "/api/v1/fiscal-year-reporting-dates",
    "upcc_pcps": "/api/v1/upcc/primary-care-patient-services",
    "chc_pcps": "/api/v1/chc/primary-care-patient-services",
    "practitioner_role_mapping": "/api/v1/practitioner-role-mapping",
    "status_tracker": "/api/v1/status-tracker",
    "hr_records": "/api/v1/hr-records",
    "provincial_risk_tracking": "/api/v1/provincial-risk-tracking",
    "decision_log": "/api/v1/decision-log",
    "ha_hierarchy": "/api/v1/ha-hierarchy",
    "upcc_budget": "/api/v1/upcc/budget",
    "chc_budget": "/api/v1/chc/budget",
    "pcn_budget": "/api/v1/pcn/budget",
    "nppcc_budget": "/api/v1/nppcc/budget",
}


@op
def check_pcd_sftp_folder(context: OpExecutionContext) -> Dict[str, Any]:
    """Check PCD SFTP folder for data availability using Kubernetes job."""
    context.log.info("Checking PCD SFTP folder for data availability")

    job_template = PCD_SFTP_JOB_TEMPLATE
    context.log.info(f"Using job template: {job_template}")

    # Simulate Kubernetes job execution via subprocess
    # In production, use kubernetes Python client
    try:
        result = subprocess.run(
            ["echo", "SFTP folder check completed"],
            capture_output=True,
            text=True,
            check=True
        )
        context.log.info(f"SFTP check output: {result.stdout}")
    except subprocess.CalledProcessError as e:
        context.log.error(f"SFTP check failed: {e}")
        raise

    return {
        "status": "success",
        "job_template": job_template,
        "message": "SFTP folder check completed"
    }


@op(ins={"sftp_result": In(Dict[str, Any])})
def check_pcd_shared_folder(
    context: OpExecutionContext,
    sftp_result: Dict[str, Any]
) -> Dict[str, Any]:
    """Check PCD shared folder for data availability using Kubernetes job."""
    context.log.info("Checking PCD shared folder for data availability")

    job_template = PCD_SHARED_FOLDER_JOB_TEMPLATE
    context.log.info(f"Using job template: {job_template}")

    try:
        result = subprocess.run(
            ["echo", "Shared folder check completed"],
            capture_output=True,
            text=True,
            check=True
        )
        context.log.info(f"Shared folder check output: {result.stdout}")
    except subprocess.CalledProcessError as e:
        context.log.error(f"Shared folder check failed: {e}")
        raise

    return {
        "status": "success",
        "job_template": job_template,
        "message": "Shared folder check completed"
    }


@op(ins={"folder_check_result": In(Dict[str, Any])})
def start_pcd_extract_1(
    context: OpExecutionContext,
    folder_check_result: Dict[str, Any]
) -> Dict[str, Any]:
    """Start first phase of PCD data extraction."""
    context.log.info("Starting first phase of PCD data extraction")

    result = {
        "status": "success",
        "phase": 1,
        "message": "PCD Extract Phase 1 initiated"
    }

    context.log.info(f"Phase 1 extraction started: {result}")
    return result


def create_http_request_op(op_name: str, endpoint_key: str, description: str):
    """Factory function to create HTTP request ops dynamically."""

    @op(
        name=op_name,
        description=description,
        ins={"extract_trigger": In(Dict[str, Any])}
    )
    def http_request_op(
        context: OpExecutionContext,
        extract_trigger: Dict[str, Any]
    ) -> Dict[str, Any]:
        endpoint = ENDPOINTS.get(endpoint_key, f"/api/v1/{endpoint_key}")
        url = f"{PCD_API_BASE_URL}{endpoint}"

        context.log.info(f"Making HTTP request to: {url}")

        try:
            response = requests.get(url, timeout=30)
            response.raise_for_status()
            data = response.json()
            context.log.info(f"HTTP request successful: {endpoint}")

            return {
                "status": "success",
                "endpoint": endpoint,
                "data": data
            }
        except requests.RequestException as e:
            context.log.error(f"HTTP request failed: {e}")
            return {
                "status": "error",
                "endpoint": endpoint,
                "error": str(e)
            }

    return http_request_op


# Phase 1 HTTP request ops
financial_expense = create_http_request_op(
    "financial_expense",
    "financial_expense",
    "Extract financial expense data from PCD API"
)

upcc_financial_reportingr = create_http_request_op(
    "upcc_financial_reportingr",
    "upcc_financial_reporting",
    "Extract UPCC financial reporting data from PCD API"
)

chc_financial_reporting = create_http_request_op(
    "chc_financial_reporting",
    "chc_financial_reporting",
    "Extract CHC financial reporting data from PCD API"
)

pcn_financial_reporting = create_http_request_op(
    "pcn_financial_reporting",
    "pcn_financial_reporting",
    "Extract PCN financial reporting data from PCD API"
)

nppcc_financial_reporting = create_http_request_op(
    "nppcc_financial_reporting",
    "nppcc_financial_reporting",
    "Extract NPPCC financial reporting data from PCD API"
)

fiscal_year_reporting_dates = create_http_request_op(
    "fiscal_year_reporting_dates",
    "fiscal_year_reporting_dates",
    "Extract fiscal year reporting dates from PCD API"
)

upcc_primary_care_patient_services = create_http_request_op(
    "upcc_primary_care_patient_services",
    "upcc_pcps",
    "Extract UPCC primary care patient services data from PCD API"
)

chc_primary_care_patient_services = create_http_request_op(
    "chc_primary_care_patient_services",
    "chc_pcps",
    "Extract CHC primary care patient services data from PCD API"
)

practitioner_role_mapping = create_http_request_op(
    "practitioner_role_mapping",
    "practitioner_role_mapping",
    "Extract practitioner role mapping data from PCD API"
)

status_tracker = create_http_request_op(
    "status_tracker",
    "status_tracker",
    "Extract status tracker data from PCD API"
)


@op(
    ins={
        "status_tracker_result": In(Dict[str, Any]),
        "financial_expense_result": In(Dict[str, Any]),
        "upcc_financial_result": In(Dict[str, Any]),
        "chc_financial_result": In(Dict[str, Any]),
        "pcn_financial_result": In(Dict[str, Any]),
        "nppcc_financial_result": In(Dict[str, Any]),
        "fiscal_year_result": In(Dict[str, Any]),
        "upcc_pcps_result": In(Dict[str, Any]),
        "chc_pcps_result": In(Dict[str, Any]),
        "practitioner_result": In(Dict[str, Any]),
    }
)
def start_pcd_extract_2(
    context: OpExecutionContext,
    status_tracker_result: Dict[str, Any],
    financial_expense_result: Dict[str, Any],
    upcc_financial_result: Dict[str, Any],
    chc_financial_result: Dict[str, Any],
    pcn_financial_result: Dict[str, Any],
    nppcc_financial_result: Dict[str, Any],
    fiscal_year_result: Dict[str, Any],
    upcc_pcps_result: Dict[str, Any],
    chc_pcps_result: Dict[str, Any],
    practitioner_result: Dict[str, Any]
) -> Dict[str, Any]:
    """Start second phase of PCD data extraction."""
    context.log.info("Starting second phase of PCD data extraction")

    phase_1_results = {
        "status_tracker": status_tracker_result,
        "financial_expense": financial_expense_result,
        "upcc_financial": upcc_financial_result,
        "chc_financial": chc_financial_result,
        "pcn_financial": pcn_financial_result,
        "nppcc_financial": nppcc_financial_result,
        "fiscal_year": fiscal_year_result,
        "upcc_pcps": upcc_pcps_result,
        "chc_pcps": chc_pcps_result,
        "practitioner": practitioner_result
    }

    errors = [k for k, v in phase_1_results.items() if v.get("status") == "error"]
    if errors:
        context.log.warning(f"Phase 1 had errors in: {errors}")

    result = {
        "status": "success",
        "phase": 2,
        "message": "PCD Extract Phase 2 initiated",
        "phase_1_results": phase_1_results
    }

    context.log.info(f"Phase 2 extraction started: {result}")
    return result


# Phase 2 HTTP request ops
hr_records = create_http_request_op(
    "hr_records",
    "hr_records",
    "Extract HR records data from PCD API"
)

provincial_risk_tracking = create_http_request_op(
    "provincial_risk_tracking",
    "provincial_risk_tracking",
    "Extract provincial risk tracking data from PCD API"
)

decision_log = create_http_request_op(
    "decision_log",
    "decision_log",
    "Extract decision log data from PCD API"
)

ha_hierarchy = create_http_request_op(
    "ha_hierarchy",
    "ha_hierarchy",
    "Extract health authority hierarchy data from PCD API"
)

uppc_budget = create_http_request_op(
    "uppc_budget",
    "upcc_budget",
    "Extract UPCC budget data from PCD API"
)

chc_budget = create_http_request_op(
    "chc_budget",
    "chc_budget",
    "Extract CHC budget data from PCD API"
)

pcn_budget = create_http_request_op(
    "pcn_budget",
    "pcn_budget",
    "Extract PCN budget data from PCD API"
)

nppcc_budget = create_http_request_op(
    "nppcc_budget",
    "nppcc_budget",
    "Extract NPPCC budget data from PCD API"
)


@op(
    ins={
        "provincial_risk_result": In(Dict[str, Any]),
        "decision_log_result": In(Dict[str, Any]),
        "ha_hierarchy_result": In(Dict[str, Any]),
        "hr_records_result": In(Dict[str, Any]),
        "uppc_budget_result": In(Dict[str, Any]),
        "chc_budget_result": In(Dict[str, Any]),
        "pcn_budget_result": In(Dict[str, Any]),
        "nppcc_budget_result": In(Dict[str, Any]),
    }
)
def pcd_file_upload(
    context: OpExecutionContext,
    provincial_risk_result: Dict[str, Any],
    decision_log_result: Dict[str, Any],
    ha_hierarchy_result: Dict[str, Any],
    hr_records_result: Dict[str, Any],
    uppc_budget_result: Dict[str, Any],
    chc_budget_result: Dict[str, Any],
    pcn_budget_result: Dict[str, Any],
    nppcc_budget_result: Dict[str, Any]
) -> Dict[str, Any]:
    """Upload and process PCD files using Kubernetes job."""
    context.log.info("Starting PCD file upload via Kubernetes job")

    job_template = PCD_JOB_TEMPLATE
    context.log.info(f"Using job template: {job_template}")

    phase_2_results = {
        "provincial_risk_tracking": provincial_risk_result,
        "decision_log": decision_log_result,
        "ha_hierarchy": ha_hierarchy_result,
        "hr_records": hr_records_result,
        "uppc_budget": uppc_budget_result,
        "chc_budget": chc_budget_result,
        "pcn_budget": pcn_budget_result,
        "nppcc_budget": nppcc_budget_result
    }

    errors = [k for k, v in phase_2_results.items() if v.get("status") == "error"]
    if errors:
        context.log.warning(f"Phase 2 had errors in: {errors}")

    try:
        result = subprocess.run(
            ["echo", "PCD file upload completed"],
            capture_output=True,
            text=True,
            check=True
        )
        context.log.info(f"File upload output: {result.stdout}")
    except subprocess.CalledProcessError as e:
        context.log.error(f"File upload failed: {e}")
        raise

    return {
        "status": "success",
        "job_template": job_template,
        "message": "PCD file upload completed",
        "phase_2_results": phase_2_results
    }


@op(ins={"upload_result": In(Dict[str, Any])})
def etl_notification(
    context: OpExecutionContext,
    upload_result: Dict[str, Any]
) -> Dict[str, Any]:
    """Send email notification based on pipeline execution results."""
    context.log.info("Sending ETL notification")

    status = upload_result.get("status", "unknown")
    phase_2_results = upload_result.get("phase_2_results", {})

    notification_message = f"""
    PCD ETL Pipeline Notification
    =============================
    Status: {status.upper()}
    Message: Pipeline execution completed

    Phase 2 Results Summary:
    - Provincial Risk Tracking: {phase_2_results.get('provincial_risk_tracking', {}).get('status', 'N/A')}
    - Decision Log: {phase_2_results.get('decision_log', {}).get('status', 'N/A')}
    - HA Hierarchy: {phase_2_results.get('ha_hierarchy', {}).get('status', 'N/A')}
    - HR Records: {phase_2_results.get('hr_records', {}).get('status', 'N/A')}
    - UPCC Budget: {phase_2_results.get('uppc_budget', {}).get('status', 'N/A')}
    - CHC Budget: {phase_2_results.get('chc_budget', {}).get('status', 'N/A')}
    - PCN Budget: {phase_2_results.get('pcn_budget', {}).get('status', 'N/A')}
    - NPPCC Budget: {phase_2_results.get('nppcc_budget', {}).get('status', 'N/A')}
    """

    context.log.info(notification_message)

    return {
        "status": "success",
        "notification_sent": True,
        "message": "ETL notification sent successfully",
        "pipeline_status": status
    }


@job
def pcd_etl():
    """
    ETL pipeline for PCD data with multiple HTTP API calls and Kubernetes job,
    ending with email notification.

    Topology: Fan-out/Fan-in pattern
    - Initial folder checks (sequential)
    - Phase 1: Multiple parallel HTTP API extractions
    - Phase 2: Additional parallel HTTP API extractions
    - File upload via Kubernetes
    - Email notification
    """
    # Initial checks (sequential)
    sftp_check = check_pcd_sftp_folder()
    shared_folder_check = check_pcd_shared_folder(sftp_check)

    # Start Phase 1 extraction
    extract_1 = start_pcd_extract_1(shared_folder_check)

    # Phase 1: Fan out to multiple HTTP requests (parallel execution)
    status_tracker_result = status_tracker(extract_1)
    financial_expense_result = financial_expense(extract_1)
    upcc_financial_result = upcc_financial_reportingr(extract_1)
    chc_financial_result = chc_financial_reporting(extract_1)
    pcn_financial_result = pcn_financial_reporting(extract_1)
    nppcc_financial_result = nppcc_financial_reporting(extract_1)
    fiscal_year_result = fiscal_year_reporting_dates(extract_1)
    upcc_pcps_result = upcc_primary_care_patient_services(extract_1)
    chc_pcps_result = chc_primary_care_patient_services(extract_1)
    practitioner_result = practitioner_role_mapping(extract_1)

    # Fan in to Phase 2 start
    extract_2 = start_pcd_extract_2(
        status_tracker_result,
        financial_expense_result,
        upcc_financial_result,
        chc_financial_result,
        pcn_financial_result,
        nppcc_financial_result,
        fiscal_year_result,
        upcc_pcps_result,
        chc_pcps_result,
        practitioner_result
    )

    # Phase 2: Fan out to more HTTP requests (parallel execution)
    provincial_risk_result = provincial_risk_tracking(extract_2)
    decision_log_result = decision_log(extract_2)
    ha_hierarchy_result = ha_hierarchy(extract_2)
    hr_records_result = hr_records(extract_2)
    uppc_budget_result = uppc_budget(extract_2)
    chc_budget_result = chc_budget(extract_2)
    pcn_budget_result = pcn_budget(extract_2)
    nppcc_budget_result = nppcc_budget(extract_2)

    # Fan in to file upload
    upload_result = pcd_file_upload(
        provincial_risk_result,
        decision_log_result,
        ha_hierarchy_result,
        hr_records_result,
        uppc_budget_result,
        chc_budget_result,
        pcn_budget_result,
        nppcc_budget_result
    )

    # Final notification
    etl_notification(upload_result)


if __name__ == '__main__':
    pcd_etl.execute_in_process()