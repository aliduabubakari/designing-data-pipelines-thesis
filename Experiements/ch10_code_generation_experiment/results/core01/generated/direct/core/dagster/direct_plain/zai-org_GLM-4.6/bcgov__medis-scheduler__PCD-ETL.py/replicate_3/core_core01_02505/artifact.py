import requests
import subprocess
from typing import Any, Dict, List
from dagster import (
    op,
    job,
    In,
    Out,
    Nothing,
    OpExecutionContext,
    configured,
    OpDefinition,
)


@op
def check_pcd_sftp_folder(context: OpExecutionContext) -> str:
    """Check PCD SFTP folder for data availability using Kubernetes job."""
    context.log.info("Checking PCD SFTP folder for data availability")
    # Simulate Kubernetes job execution
    job_template = context.op_config.get("job_template_file", "pcd_emtysftp_job")
    context.log.info(f"Running Kubernetes job with template: {job_template}")
    # In real implementation, this would trigger a Kubernetes job
    return "sftp_check_complete"


@op
def check_pcd_shared_folder(context: OpExecutionContext, sftp_result: str) -> str:
    """Check PCD shared folder for data availability using Kubernetes job."""
    context.log.info("Checking PCD shared folder for data availability")
    job_template = context.op_config.get("job_template_file", "pcd_emtydir_job")
    context.log.info(f"Running Kubernetes job with template: {job_template}")
    return "shared_folder_check_complete"


@op
def start_pcd_extract_1(context: OpExecutionContext) -> str:
    """Start first phase of PCD data extraction."""
    context.log.info("Starting first phase of PCD data extraction")
    # Using shell command as placeholder for unknown mechanism
    result = subprocess.run(["echo", "Starting PCD Extract Phase 1"], capture_output=True, text=True)
    context.log.info(f"Extract 1 output: {result.stdout}")
    return "extract_1_started"


@op
def extract_financial_expense(context: OpExecutionContext) -> Dict[str, Any]:
    """Extract financial expense data from PCD API."""
    endpoint = context.op_config.get("endpoint", "https://api.pcd.gov.bc.ca/financial-expense")
    context.log.info(f"Extracting financial expense data from {endpoint}")
    response = requests.get(endpoint, timeout=30)
    response.raise_for_status()
    return {"data": response.json(), "source": "financial_expense"}


@op
def extract_upcc_financial_reporting(context: OpExecutionContext) -> Dict[str, Any]:
    """Extract UPCC financial reporting data from PCD API."""
    endpoint = context.op_config.get("endpoint", "https://api.pcd.gov.bc.ca/upcc-financial-reporting")
    context.log.info(f"Extracting UPCC financial reporting data from {endpoint}")
    response = requests.get(endpoint, timeout=30)
    response.raise_for_status()
    return {"data": response.json(), "source": "upcc_financial_reporting"}


@op
def extract_chc_financial_reporting(context: OpExecutionContext) -> Dict[str, Any]:
    """Extract CHC financial reporting data from PCD API."""
    endpoint = context.op_config.get("endpoint", "https://api.pcd.gov.bc.ca/chc-financial-reporting")
    context.log.info(f"Extracting CHC financial reporting data from {endpoint}")
    response = requests.get(endpoint, timeout=30)
    response.raise_for_status()
    return {"data": response.json(), "source": "chc_financial_reporting"}


@op
def extract_pcn_financial_reporting(context: OpExecutionContext) -> Dict[str, Any]:
    """Extract PCN financial reporting data from PCD API."""
    endpoint = context.op_config.get("endpoint", "https://api.pcd.gov.bc.ca/pcn-financial-reporting")
    context.log.info(f"Extracting PCN financial reporting data from {endpoint}")
    response = requests.get(endpoint, timeout=30)
    response.raise_for_status()
    return {"data": response.json(), "source": "pcn_financial_reporting"}


@op
def extract_nppcc_financial_reporting(context: OpExecutionContext) -> Dict[str, Any]:
    """Extract NPPCC financial reporting data from PCD API."""
    endpoint = context.op_config.get("endpoint", "https://api.pcd.gov.bc.ca/nppcc-financial-reporting")
    context.log.info(f"Extracting NPPCC financial reporting data from {endpoint}")
    response = requests.get(endpoint, timeout=30)
    response.raise_for_status()
    return {"data": response.json(), "source": "nppcc_financial_reporting"}


@op
def extract_fiscal_year_reporting_dates(context: OpExecutionContext) -> Dict[str, Any]:
    """Extract fiscal year reporting dates from PCD API."""
    endpoint = context.op_config.get("endpoint", "https://api.pcd.gov.bc.ca/fiscal-year-dates")
    context.log.info(f"Extracting fiscal year reporting dates from {endpoint}")
    response = requests.get(endpoint, timeout=30)
    response.raise_for_status()
    return {"data": response.json(), "source": "fiscal_year_dates"}


@op
def extract_upcc_primary_care_patient_services(context: OpExecutionContext) -> Dict[str, Any]:
    """Extract UPCC primary care patient services data from PCD API."""
    endpoint = context.op_config.get("endpoint", "https://api.pcd.gov.bc.ca/upcc-pcps")
    context.log.info(f"Extracting UPCC primary care patient services data from {endpoint}")
    response = requests.get(endpoint, timeout=30)
    response.raise_for_status()
    return {"data": response.json(), "source": "upcc_pcps"}


@op
def extract_chc_primary_care_patient_services(context: OpExecutionContext) -> Dict[str, Any]:
    """Extract CHC primary care patient services data from PCD API."""
    endpoint = context.op_config.get("endpoint", "https://api.pcd.gov.bc.ca/chc-pcps")
    context.log.info(f"Extracting CHC primary care patient services data from {endpoint}")
    response = requests.get(endpoint, timeout=30)
    response.raise_for_status()
    return {"data": response.json(), "source": "chc_pcps"}


@op
def extract_practitioner_role_mapping(context: OpExecutionContext) -> Dict[str, Any]:
    """Extract practitioner role mapping data from PCD API."""
    endpoint = context.op_config.get("endpoint", "https://api.pcd.gov.bc.ca/practitioner-role-mapping")
    context.log.info(f"Extracting practitioner role mapping data from {endpoint}")
    response = requests.get(endpoint, timeout=30)
    response.raise_for_status()
    return {"data": response.json(), "source": "practitioner_role_mapping"}


@op
def extract_status_tracker(context: OpExecutionContext) -> Dict[str, Any]:
    """Extract status tracker data from PCD API."""
    endpoint = context.op_config.get("endpoint", "https://api.pcd.gov.bc.ca/status-tracker")
    context.log.info(f"Extracting status tracker data from {endpoint}")
    response = requests.get(endpoint, timeout=30)
    response.raise_for_status()
    return {"data": response.json(), "source": "status_tracker"}


@op
def start_pcd_extract_2(
    context: OpExecutionContext,
    extract_1_result: str,
    financial_expense: Dict[str, Any],
    upcc_financial: Dict[str, Any],
    chc_financial: Dict[str, Any],
    pcn_financial: Dict[str, Any],
    nppcc_financial: Dict[str, Any],
    fiscal_dates: Dict[str, Any],
    upcc_pcps: Dict[str, Any],
    chc_pcps: Dict[str, Any],
    practitioner_mapping: Dict[str, Any],
    status_tracker: Dict[str, Any],
) -> str:
    """Start second phase of PCD data extraction."""
    context.log.info("Starting second phase of PCD data extraction")
    context.log.info(f"Received {len([financial_expense, upcc_financial, chc_financial, pcn_financial, nppcc_financial, fiscal_dates, upcc_pcps, chc_pcps, practitioner_mapping, status_tracker])} datasets from phase 1")
    result = subprocess.run(["echo", "Starting PCD Extract Phase 2"], capture_output=True, text=True)
    context.log.info(f"Extract 2 output: {result.stdout}")
    return "extract_2_started"


@op
def extract_provincial_risk_tracking(context: OpExecutionContext) -> Dict[str, Any]:
    """Extract provincial risk tracking data from PCD API."""
    endpoint = context.op_config.get("endpoint", "https://api.pcd.gov.bc.ca/provincial-risk-tracking")
    context.log.info(f"Extracting provincial risk tracking data from {endpoint}")
    response = requests.get(endpoint, timeout=30)
    response.raise_for_status()
    return {"data": response.json(), "source": "provincial_risk_tracking"}


@op
def extract_decision_log(context: OpExecutionContext) -> Dict[str, Any]:
    """Extract decision log data from PCD API."""
    endpoint = context.op_config.get("endpoint", "https://api.pcd.gov.bc.ca/decision-log")
    context.log.info(f"Extracting decision log data from {endpoint}")
    response = requests.get(endpoint, timeout=30)
    response.raise_for_status()
    return {"data": response.json(), "source": "decision_log"}


@op
def extract_ha_hierarchy(context: OpExecutionContext) -> Dict[str, Any]:
    """Extract health authority hierarchy data from PCD API."""
    endpoint = context.op_config.get("endpoint", "https://api.pcd.gov.bc.ca/ha-hierarchy")
    context.log.info(f"Extracting health authority hierarchy data from {endpoint}")
    response = requests.get(endpoint, timeout=30)
    response.raise_for_status()
    return {"data": response.json(), "source": "ha_hierarchy"}


@op
def extract_hr_records(context: OpExecutionContext) -> Dict[str, Any]:
    """Extract HR records data from PCD API."""
    endpoint = context.op_config.get("endpoint", "https://api.pcd.gov.bc.ca/hr-records")
    context.log.info(f"Extracting HR records data from {endpoint}")
    response = requests.get(endpoint, timeout=30)
    response.raise_for_status()
    return {"data": response.json(), "source": "hr_records"}


@op
def extract_uppc_budget(context: OpExecutionContext) -> Dict[str, Any]:
    """Extract UPCC budget data from PCD API."""
    endpoint = context.op_config.get("endpoint", "https://api.pcd.gov.bc.ca/uppc-budget")
    context.log.info(f"Extracting UPCC budget data from {endpoint}")
    response = requests.get(endpoint, timeout=30)
    response.raise_for_status()
    return {"data": response.json(), "source": "uppc_budget"}


@op
def extract_chc_budget(context: OpExecutionContext) -> Dict[str, Any]:
    """Extract CHC budget data from PCD API."""
    endpoint = context.op_config.get("endpoint", "https://api.pcd.gov.bc.ca/chc-budget")
    context.log.info(f"Extracting CHC budget data from {endpoint}")
    response = requests.get(endpoint, timeout=30)
    response.raise_for_status()
    return {"data": response.json(), "source": "chc_budget"}


@op
def extract_pcn_budget(context: OpExecutionContext) -> Dict[str, Any]:
    """Extract PCN budget data from PCD API."""
    endpoint = context.op_config.get("endpoint", "https://api.pcd.gov.bc.ca/pcn-budget")
    context.log.info(f"Extracting PCN budget data from {endpoint}")
    response = requests.get(endpoint, timeout=30)
    response.raise_for_status()
    return {"data": response.json(), "source": "pcn_budget"}


@op
def extract_nppcc_budget(context: OpExecutionContext) -> Dict[str, Any]:
    """Extract NPPCC budget data from PCD API."""
    endpoint = context.op_config.get("endpoint", "https://api.pcd.gov.bc.ca/nppcc-budget")
    context.log.info(f"Extracting NPPCC budget data from {endpoint}")
    response = requests.get(endpoint, timeout=30)
    response.raise_for_status()
    return {"data": response.json(), "source": "nppcc_budget"}


@op
def pcd_file_upload(
    context: OpExecutionContext,
    extract_2_result: str,
    provincial_risk: Dict[str, Any],
    decision_log: Dict[str, Any],
    ha_hierarchy: Dict[str, Any],
    hr_records: Dict[str, Any],
    uppc_budget: Dict[str, Any],
    chc_budget: Dict[str, Any],
    pcn_budget: Dict[str, Any],
    nppcc_budget: Dict[str, Any],
) -> str:
    """Upload and process PCD files using Kubernetes job."""
    context.log.info("Uploading and processing PCD files")
    job_template = context.op_config.get("job_template_file", "pcd_job")
    context.log.info(f"Running Kubernetes job with template: {job_template}")
    
    datasets = [provincial_risk, decision_log, ha_hierarchy, hr_records, uppc_budget, chc_budget, pcn_budget, nppcc_budget]
    context.log.info(f"Processing {len(datasets)} datasets")
    
    # Simulate Kubernetes job execution
    return "file_upload_complete"


@op
def etl_notification(context: OpExecutionContext, upload_result: str) -> None:
    """Send email notification based on pipeline execution results."""
    context.log.info("Sending ETL notification")
    context.log.info(f"Pipeline completed with status: {upload_result}")
    
    # Simulate email notification
    notification_config = context.op_config.get("notification", {})
    recipient = notification_config.get("recipient", "admin@example.com")
    context.log.info(f"Sending notification to: {recipient}")
    
    # In real implementation, this would send an email
    context.log.info("ETL notification sent successfully")


@job
def pcd_etl_job():
    """ETL pipeline for PCD data with multiple HTTP API calls and Kubernetes job."""
    # Initial checks
    sftp_result = check_pcd_sftp_folder()
    shared_folder_result = check_pcd_shared_folder(sftp_result)
    
    # First extraction phase
    extract_1_result = start_pcd_extract_1(shared_folder_result)
    
    # Parallel extractions in phase 1
    financial_expense = extract_financial_expense()
    upcc_financial = extract_upcc_financial_reporting()
    chc_financial = extract_chc_financial_reporting()
    pcn_financial = extract_pcn_financial_reporting()
    nppcc_financial = extract_nppcc_financial_reporting()
    fiscal_dates = extract_fiscal_year_reporting_dates()
    upcc_pcps = extract_upcc_primary_care_patient_services()
    chc_pcps = extract_chc_primary_care_patient_services()
    practitioner_mapping = extract_practitioner_role_mapping()
    status_tracker = extract_status_tracker()
    
    # Second extraction phase
    extract_2_result = start_pcd_extract_2(
        extract_1_result,
        financial_expense,
        upcc_financial,
        chc_financial,
        pcn_financial,
        nppcc_financial,
        fiscal_dates,
        upcc_pcps,
        chc_pcps,
        practitioner_mapping,
        status_tracker,
    )
    
    # Parallel extractions in phase 2
    provincial_risk = extract_provincial_risk_tracking()
    decision_log = extract_decision_log()
    ha_hierarchy = extract_ha_hierarchy()
    hr_records = extract_hr_records()
    uppc_budget = extract_uppc_budget()
    chc_budget = extract_chc_budget()
    pcn_budget = extract_pcn_budget()
    nppcc_budget = extract_nppcc_budget()
    
    # File upload and notification
    upload_result = pcd_file_upload(
        extract_2_result,
        provincial_risk,
        decision_log,
        ha_hierarchy,
        hr_records,
        uppc_budget,
        chc_budget,
        pcn_budget,
        nppcc_budget,
    )
    etl_notification(upload_result)


if __name__ == "__main__":
    pcd_etl_job.execute_in_process()