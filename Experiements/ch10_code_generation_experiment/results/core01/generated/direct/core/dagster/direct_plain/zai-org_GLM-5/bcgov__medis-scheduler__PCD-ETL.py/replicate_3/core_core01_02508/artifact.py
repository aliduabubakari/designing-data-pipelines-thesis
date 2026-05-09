"""
Dagster Job: pcd-etl
ETL pipeline for PCD data with multiple HTTP API calls and Kubernetes job,
ending with email notification.

Topology: Fan-out/Fan-in pattern
- Phase 1: Check folders, then fan out to multiple API calls
- Phase 2: Fan out to more API calls, then converge to file upload
- Final: Email notification
"""

from typing import Any, Dict

import requests
from dagster import (
    job,
    op,
    resource,
    OpExecutionContext,
)


# Resource definitions
class PCDAPIClient:
    """Client for PCD API HTTP requests."""

    def __init__(self, base_url: str = "https://api.pcd.example.com"):
        self.base_url = base_url

    def get(self, endpoint: str) -> Dict[str, Any]:
        """Perform GET request to PCD API endpoint."""
        url = f"{self.base_url}/{endpoint}"
        response = requests.get(url, timeout=30)
        response.raise_for_status()
        return response.json()


class KubernetesJobRunner:
    """Simulated Kubernetes job runner for local execution."""

    def run_job(self, job_template: str) -> bool:
        """Run a Kubernetes job from template file."""
        # In production, this would use kubernetes client
        # For local execution, we simulate success
        print(f"Running Kubernetes job from template: {job_template}")
        return True


class EmailNotifier:
    """Email notification service."""

    def send_notification(
        self, subject: str, body: str, recipients: list
    ) -> bool:
        """Send email notification."""
        # In production, this would send actual emails
        print(f"Sending email to {recipients}: {subject}")
        print(f"Body: {body}")
        return True


@resource
def pcd_api_client_resource(_):
    """Resource for PCD API client."""
    return PCDAPIClient()


@resource
def kubernetes_runner_resource(_):
    """Resource for Kubernetes job execution."""
    return KubernetesJobRunner()


@resource
def email_notifier_resource(_):
    """Resource for email notifications."""
    return EmailNotifier()


# Ops for Kubernetes jobs
@op(required_resource_keys={"kubernetes_runner"})
def check_pcd_sftp_folder(context: OpExecutionContext) -> str:
    """Check PCD SFTP folder for data availability."""
    job_template = "pcd_emtysftp_job.yaml"
    context.log.info(f"Checking PCD SFTP folder using template: {job_template}")

    success = context.resources.kubernetes_runner.run_job(job_template)
    if not success:
        raise Exception("Failed to check PCD SFTP folder")

    return "sftp_check_complete"


@op(required_resource_keys={"kubernetes_runner"})
def check_pcd_shared_folder(
    context: OpExecutionContext, sftp_status: str
) -> str:
    """Check PCD shared folder for data availability."""
    job_template = "pcd_emtydir_job.yaml"
    context.log.info(f"Checking PCD shared folder using template: {job_template}")

    success = context.resources.kubernetes_runner.run_job(job_template)
    if not success:
        raise Exception("Failed to check PCD shared folder")

    return "shared_folder_check_complete"


# Ops for extraction phases
@op
def start_pcd_extract_1(context: OpExecutionContext, folder_status: str) -> str:
    """Start first phase of PCD data extraction."""
    context.log.info("Starting PCD Extract Phase 1")
    return "extract_1_started"


@op
def start_pcd_extract_2(
    context: OpExecutionContext,
    status_tracker: Dict,
    financial_expense: Dict,
    upcc_financial: Dict,
    chc_financial: Dict,
    pcn_financial: Dict,
    nppcc_financial: Dict,
    fiscal_year: Dict,
    upcc_patient_services: Dict,
    chc_patient_services: Dict,
    practitioner_role: Dict,
) -> str:
    """Start second phase of PCD data extraction."""
    context.log.info("Starting PCD Extract Phase 2")
    context.log.info(
        "Processed 10 data sources from Phase 1"
    )
    return "extract_2_started"


# HTTP Request Ops for Phase 1
@op(required_resource_keys={"pcd_api_client"})
def status_tracker(
    context: OpExecutionContext, extract_status: str
) -> Dict[str, Any]:
    """Extract status tracker data from PCD API."""
    endpoint = "status-tracker"
    context.log.info(f"Fetching status tracker from: {endpoint}")
    return context.resources.pcd_api_client.get(endpoint)


@op(required_resource_keys={"pcd_api_client"})
def financial_expense(
    context: OpExecutionContext, extract_status: str
) -> Dict[str, Any]:
    """Extract financial expense data from PCD API."""
    endpoint = "financial-expense"
    context.log.info(f"Fetching financial expense from: {endpoint}")
    return context.resources.pcd_api_client.get(endpoint)


@op(required_resource_keys={"pcd_api_client"})
def upcc_financial_reportingr(
    context: OpExecutionContext, extract_status: str
) -> Dict[str, Any]:
    """Extract UPCC financial reporting data from PCD API."""
    endpoint = "upcc-financial-reporting"
    context.log.info(f"Fetching UPCC financial reporting from: {endpoint}")
    return context.resources.pcd_api_client.get(endpoint)


@op(required_resource_keys={"pcd_api_client"})
def chc_financial_reporting(
    context: OpExecutionContext, extract_status: str
) -> Dict[str, Any]:
    """Extract CHC financial reporting data from PCD API."""
    endpoint = "chc-financial-reporting"
    context.log.info(f"Fetching CHC financial reporting from: {endpoint}")
    return context.resources.pcd_api_client.get(endpoint)


@op(required_resource_keys={"pcd_api_client"})
def pcn_financial_reporting(
    context: OpExecutionContext, extract_status: str
) -> Dict[str, Any]:
    """Extract PCN financial reporting data from PCD API."""
    endpoint = "pcn-financial-reporting"
    context.log.info(f"Fetching PCN financial reporting from: {endpoint}")
    return context.resources.pcd_api_client.get(endpoint)


@op(required_resource_keys={"pcd_api_client"})
def nppcc_financial_reporting(
    context: OpExecutionContext, extract_status: str
) -> Dict[str, Any]:
    """Extract NPPCC financial reporting data from PCD API."""
    endpoint = "nppcc-financial-reporting"
    context.log.info(f"Fetching NPPCC financial reporting from: {endpoint}")
    return context.resources.pcd_api_client.get(endpoint)


@op(required_resource_keys={"pcd_api_client"})
def fiscal_year_reporting_dates(
    context: OpExecutionContext, extract_status: str
) -> Dict[str, Any]:
    """Extract fiscal year reporting dates from PCD API."""
    endpoint = "fiscal-year-reporting-dates"
    context.log.info(f"Fetching fiscal year reporting dates from: {endpoint}")
    return context.resources.pcd_api_client.get(endpoint)


@op(required_resource_keys={"pcd_api_client"})
def upcc_primary_care_patient_services(
    context: OpExecutionContext, extract_status: str
) -> Dict[str, Any]:
    """Extract UPCC primary care patient services data from PCD API."""
    endpoint = "upcc-primary-care-patient-services"
    context.log.info(
        f"Fetching UPCC primary care patient services from: {endpoint}"
    )
    return context.resources.pcd_api_client.get(endpoint)


@op(required_resource_keys={"pcd_api_client"})
def chc_primary_care_patient_services(
    context: OpExecutionContext, extract_status: str
) -> Dict[str, Any]:
    """Extract CHC primary care patient services data from PCD API."""
    endpoint = "chc-primary-care-patient-services"
    context.log.info(
        f"Fetching CHC primary care patient services from: {endpoint}"
    )
    return context.resources.pcd_api_client.get(endpoint)


@op(required_resource_keys={"pcd_api_client"})
def practitioner_role_mapping(
    context: OpExecutionContext, extract_status: str
) -> Dict[str, Any]:
    """Extract practitioner role mapping data from PCD API."""
    endpoint = "practitioner-role-mapping"
    context.log.info(f"Fetching practitioner role mapping from: {endpoint}")
    return context.resources.pcd_api_client.get(endpoint)


# HTTP Request Ops for Phase 2
@op(required_resource_keys={"pcd_api_client"})
def provincial_risk_tracking(
    context: OpExecutionContext, extract_status: str
) -> Dict[str, Any]:
    """Extract provincial risk tracking data from PCD API."""
    endpoint = "provincial-risk-tracking"
    context.log.info(f"Fetching provincial risk tracking from: {endpoint}")
    return context.resources.pcd_api_client.get(endpoint)


@op(required_resource_keys={"pcd_api_client"})
def decision_log(
    context: OpExecutionContext, extract_status: str
) -> Dict[str, Any]:
    """Extract decision log data from PCD API."""
    endpoint = "decision-log"
    context.log.info(f"Fetching decision log from: {endpoint}")
    return context.resources.pcd_api_client.get(endpoint)


@op(required_resource_keys={"pcd_api_client"})
def ha_hierarchy(
    context: OpExecutionContext, extract_status: str
) -> Dict[str, Any]:
    """Extract health authority hierarchy data from PCD API."""
    endpoint = "ha-hierarchy"
    context.log.info(f"Fetching HA hierarchy from: {endpoint}")
    return context.resources.pcd_api_client.get(endpoint)


@op(required_resource_keys={"pcd_api_client"})
def hr_records(
    context: OpExecutionContext, extract_status: str
) -> Dict[str, Any]:
    """Extract HR records data from PCD API."""
    endpoint = "hr-records"
    context.log.info(f"Fetching HR Records from: {endpoint}")
    return context.resources.pcd_api_client.get(endpoint)


@op(required_resource_keys={"pcd_api_client"})
def uppc_budget(
    context: OpExecutionContext, extract_status: str
) -> Dict[str, Any]:
    """Extract UPCC budget data from PCD API."""
    endpoint = "upcc-budget"
    context.log.info(f"Fetching UPCC budget from: {endpoint}")
    return context.resources.pcd_api_client.get(endpoint)


@op(required_resource_keys={"pcd_api_client"})
def chc_budget(
    context: OpExecutionContext, extract_status: str
) -> Dict[str, Any]:
    """Extract CHC budget data from PCD API."""
    endpoint = "chc-budget"
    context.log.info(f"Fetching CHC budget from: {endpoint}")
    return context.resources.pcd_api_client.get(endpoint)


@op(required_resource_keys={"pcd_api_client"})
def pcn_budget(
    context: OpExecutionContext, extract_status: str
) -> Dict[str, Any]:
    """Extract PCN budget data from PCD API."""
    endpoint = "pcn-budget"
    context.log.info(f"Fetching PCN budget from: {endpoint}")
    return context.resources.pcd_api_client.get(endpoint)


@op(required_resource_keys={"pcd_api_client"})
def nppcc_budget(
    context: OpExecutionContext, extract_status: str
) -> Dict[str, Any]:
    """Extract NPPCC budget data from PCD API."""
    endpoint = "nppcc-budget"
    context.log.info(f"Fetching NPPCC budget from: {endpoint}")
    return context.resources.pcd_api_client.get(endpoint)


# File Upload Op
@op(required_resource_keys={"kubernetes_runner"})
def pcd_file_upload(
    context: OpExecutionContext,
    provincial_risk: Dict,
    decision: Dict,
    hierarchy: Dict,
    hr: Dict,
    upcc_bud: Dict,
    chc_bud: Dict,
    pcn_bud: Dict,
    nppcc_bud: Dict,
) -> str:
    """Upload and process PCD files using Kubernetes job."""
    job_template = "pcd_job.yaml"
    context.log.info(f"Uploading PCD files using template: {job_template}")

    success = context.resources.kubernetes_runner.run_job(job_template)
    if not success:
        raise Exception("Failed to upload PCD files")

    return "upload_complete"


# Notification Op
@op(required_resource_keys={"email_notifier"})
def etl_notification(
    context: OpExecutionContext, upload_status: str
) -> str:
    """Send email notification based on pipeline execution results."""
    context.log.info("Sending ETL completion notification")

    subject = "PCD ETL Pipeline Completed Successfully"
    body = f"PCD ETL pipeline has completed successfully. Status: {upload_status}"
    recipients = ["data-team@example.com"]

    context.resources.email_notifier.send_notification(
        subject, body, recipients
    )
    return "notification_sent"


@job(
    resource_defs={
        "pcd_api_client": pcd_api_client_resource,
        "kubernetes_runner": kubernetes_runner_resource,
        "email_notifier": email_notifier_resource,
    }
)
def pcd_etl():
    """
    ETL pipeline for PCD data with multiple HTTP API calls and Kubernetes job,
    ending with email notification.

    Topology: Fan-out/Fan-in pattern
    - Phase 1: Check folders, then fan out to multiple API calls
    - Phase 2: Fan out to more API calls, then converge to file upload
    - Final: Email notification
    """
    # Initial checks (sequential)
    sftp_status = check_pcd_sftp_folder()
    folder_status = check_pcd_shared_folder(sftp_status)

    # Start Phase 1 extraction
    extract_1_status = start_pcd_extract_1(folder_status)

    # Fan out: Phase 1 API calls (parallel execution)
    st_result = status_tracker(extract_1_status)
    fe_result = financial_expense(extract_1_status)
    ufr_result = upcc_financial_reportingr(extract_1_status)
    cfr_result = chc_financial_reporting(extract_1_status)
    pfr_result = pcn_financial_reporting(extract_1_status)
    nfr_result = nppcc_financial_reporting(extract_1_status)
    fyrd_result = fiscal_year_reporting_dates(extract_1_status)
    upcc_pcs_result = upcc_primary_care_patient_services(extract_1_status)
    chc_pcs_result = chc_primary_care_patient_services(extract_1_status)
    prm_result = practitioner_role_mapping(extract_1_status)

    # Fan in: Start Phase 2 after all Phase 1 API calls complete
    extract_2_status = start_pcd_extract_2(
        st_result,
        fe_result,
        ufr_result,
        cfr_result,
        pfr_result,
        nfr_result,
        fyrd_result,
        upcc_pcs_result,
        chc_pcs_result,
        prm_result,
    )

    # Fan out: Phase 2 API calls (parallel execution)
    prt_result = provincial_risk_tracking(extract_2_status)
    dl_result = decision_log(extract_2_status)
    hh_result = ha_hierarchy(extract_2_status)
    hr_result = hr_records(extract_2_status)
    ub_result = uppc_budget(extract_2_status)
    cb_result = chc_budget(extract_2_status)
    pb_result = pcn_budget(extract_2_status)
    nb_result = nppcc_budget(extract_2_status)

    # Fan in: File upload after all Phase 2 API calls complete
    upload_status = pcd_file_upload(
        prt_result,
        dl_result,
        hh_result,
        hr_result,
        ub_result,
        cb_result,
        pb_result,
        nb_result,
    )

    # Final notification
    etl_notification(upload_status)


if __name__ == "__main__":
    pcd_etl.execute_in_process()