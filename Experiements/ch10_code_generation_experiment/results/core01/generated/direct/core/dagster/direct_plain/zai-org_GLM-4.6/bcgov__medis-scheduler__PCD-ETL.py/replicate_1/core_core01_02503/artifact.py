import os
import requests
import subprocess
from typing import Dict, Any

from dagster import (
    op,
    job,
    In,
    Out,
    Nothing,
    OpExecutionContext,
    configured,
)


@op
def check_pcd_sftp_folder(context: OpExecutionContext) -> Nothing:
    """Check PCD SFTP folder for data availability using Kubernetes job."""
    context.log.info("Checking PCD SFTP folder for data availability")
    # In a real implementation, this would trigger a Kubernetes job
    # For now, we'll simulate the check
    job_template = os.getenv("PCD_EMTYSFTP_JOB", "pcd-sftp-check-job")
    context.log.info(f"Would run Kubernetes job with template: {job_template}")
    return Nothing


@op
def check_pcd_shared_folder(context: OpExecutionContext) -> Nothing:
    """Check PCD shared folder for data availability using Kubernetes job."""
    context.log.info("Checking PCD shared folder for data availability")
    # In a real implementation, this would trigger a Kubernetes job
    job_template = os.getenv("PCD_EMTYDIR_JOB", "pcd-shared-check-job")
    context.log.info(f"Would run Kubernetes job with template: {job_template}")
    return Nothing


@op
def start_pcd_extract_1(context: OpExecutionContext) -> Nothing:
    """Start first phase of PCD data extraction."""
    context.log.info("Starting first phase of PCD data extraction")
    # Simulate starting the extraction process
    return Nothing


@op
def extract_financial_expense(context: OpExecutionContext) -> Dict[str, Any]:
    """Extract financial expense data from PCD API."""
    endpoint = os.getenv("PCD_FINANCIAL_EXPENSE_URL", "https://api.pcd.gov.bc.ca/financial-expense")
    context.log.info(f"Extracting financial expense data from {endpoint}")
    
    response = requests.get(endpoint)
    response.raise_for_status()
    data = response.json()
    
    context.log.info(f"Successfully extracted {len(data)} financial expense records")
    return {"endpoint": endpoint, "data": data}


@op
def extract_upcc_financial_reporting(context: OpExecutionContext) -> Dict[str, Any]:
    """Extract UPCC financial reporting data from PCD API."""
    endpoint = os.getenv("PCD_UPCC_FINANCIAL_REPORTING_URL", "https://api.pcd.gov.bc.ca/upcc-financial-reporting")
    context.log.info(f"Extracting UPCC financial reporting data from {endpoint}")
    
    response = requests.get(endpoint)
    response.raise_for_status()
    data = response.json()
    
    context.log.info(f"Successfully extracted {len(data)} UPCC financial reporting records")
    return {"endpoint": endpoint, "data": data}


@op
def extract_chc_financial_reporting(context: OpExecutionContext) -> Dict[str, Any]:
    """Extract CHC financial reporting data from PCD API."""
    endpoint = os.getenv("PCD_CHC_FINANCIAL_REPORTING_URL", "https://api.pcd.gov.bc.ca/chc-financial-reporting")
    context.log.info(f"Extracting CHC financial reporting data from {endpoint}")
    
    response = requests.get(endpoint)
    response.raise_for_status()
    data = response.json()
    
    context.log.info(f"Successfully extracted {len(data)} CHC financial reporting records")
    return {"endpoint": endpoint, "data": data}


@op
def extract_pcn_financial_reporting(context: OpExecutionContext) -> Dict[str, Any]:
    """Extract PCN financial reporting data from PCD API."""
    endpoint = os.getenv("PCD_PCN_FINANCIAL_REPORTING_URL", "https://api.pcd.gov.bc.ca/pcn-financial-reporting")
    context.log.info(f"Extracting PCN financial reporting data from {endpoint}")
    
    response = requests.get(endpoint)
    response.raise_for_status()
    data = response.json()
    
    context.log.info(f"Successfully extracted {len(data)} PCN financial reporting records")
    return {"endpoint": endpoint, "data": data}


@op
def extract_nppcc_financial_reporting(context: OpExecutionContext) -> Dict[str, Any]:
    """Extract NPPCC financial reporting data from PCD API."""
    endpoint = os.getenv("PCD_NPPCC_FINANCIAL_REPORTING_URL", "https://api.pcd.gov.bc.ca/nppcc-financial-reporting")
    context.log.info(f"Extracting NPPCC financial reporting data from {endpoint}")
    
    response = requests.get(endpoint)
    response.raise_for_status()
    data = response.json()
    
    context.log.info(f"Successfully extracted {len(data)} NPPCC financial reporting records")
    return {"endpoint": endpoint, "data": data}


@op
def extract_fiscal_year_reporting_dates(context: OpExecutionContext) -> Dict[str, Any]:
    """Extract fiscal year reporting dates from PCD API."""
    endpoint = os.getenv("PCD_FISCAL_YEAR_REPORTING_DATES_URL", "https://api.pcd.gov.bc.ca/fiscal-year-dates")
    context.log.info(f"Extracting fiscal year reporting dates from {endpoint}")
    
    response = requests.get(endpoint)
    response.raise_for_status()
    data = response.json()
    
    context.log.info(f"Successfully extracted {len(data)} fiscal year reporting dates")
    return {"endpoint": endpoint, "data": data}


@op
def extract_upcc_primary_care_patient_services(context: OpExecutionContext) -> Dict[str, Any]:
    """Extract UPCC primary care patient services data from PCD API."""
    endpoint = os.getenv("PCD_UPCC_PCPS_URL", "https://api.pcd.gov.bc.ca/upcc-pcps")
    context.log.info(f"Extracting UPCC primary care patient services data from {endpoint}")
    
    response = requests.get(endpoint)
    response.raise_for_status()
    data = response.json()
    
    context.log.info(f"Successfully extracted {len(data)} UPCC PCPS records")
    return {"endpoint": endpoint, "data": data}


@op
def extract_chc_primary_care_patient_services(context: OpExecutionContext) -> Dict[str, Any]:
    """Extract CHC primary care patient services data from PCD API."""
    endpoint = os.getenv("PCD_CHC_PCPS_URL", "https://api.pcd.gov.bc.ca/chc-pcps")
    context.log.info(f"Extracting CHC primary care patient services data from {endpoint}")
    
    response = requests.get(endpoint)
    response.raise_for_status()
    data = response.json()
    
    context.log.info(f"Successfully extracted {len(data)} CHC PCPS records")
    return {"endpoint": endpoint, "data": data}


@op
def extract_practitioner_role_mapping(context: OpExecutionContext) -> Dict[str, Any]:
    """Extract practitioner role mapping data from PCD API."""
    endpoint = os.getenv("PCD_PRACTITIONER_ROLE_MAPPING_URL", "https://api.pcd.gov.bc.ca/practitioner-role-mapping")
    context.log.info(f"Extracting practitioner role mapping data from {endpoint}")
    
    response = requests.get(endpoint)
    response.raise_for_status()
    data = response.json()
    
    context.log.info(f"Successfully extracted {len(data)} practitioner role mapping records")
    return {"endpoint": endpoint, "data": data}


@op
def extract_status_tracker(context: OpExecutionContext) -> Dict[str, Any]:
    """Extract status tracker data from PCD API."""
    endpoint = os.getenv("PCD_STATUS_TRACKER_URL", "https://api.pcd.gov.bc.ca/status-tracker")
    context.log.info(f"Extracting status tracker data from {endpoint}")
    
    response = requests.get(endpoint)
    response.raise_for_status()
    data = response.json()
    
    context.log.info(f"Successfully extracted {len(data)} status tracker records")
    return {"endpoint": endpoint, "data": data}


@op
def start_pcd_extract_2(
    context: OpExecutionContext,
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
) -> Nothing:
    """Start second phase of PCD data extraction."""
    context.log.info("Starting second phase of PCD data extraction")
    context.log.info("First phase data collected successfully")
    return Nothing


@op
def extract_provincial_risk_tracking(context: OpExecutionContext) -> Dict[str, Any]:
    """Extract provincial risk tracking data from PCD API."""
    endpoint = os.getenv("PCD_PROVINCIAL_RISK_TRACKING_URL", "https://api.pcd.gov.bc.ca/provincial-risk-tracking")
    context.log.info(f"Extracting provincial risk tracking data from {endpoint}")
    
    response = requests.get(endpoint)
    response.raise_for_status()
    data = response.json()
    
    context.log.info(f"Successfully extracted {len(data)} provincial risk tracking records")
    return {"endpoint": endpoint, "data": data}


@op
def extract_decision_log(context: OpExecutionContext) -> Dict[str, Any]:
    """Extract decision log data from PCD API."""
    endpoint = os.getenv("PCD_DECISION_LOG_URL", "https://api.pcd.gov.bc.ca/decision-log")
    context.log.info(f"Extracting decision log data from {endpoint}")
    
    response = requests.get(endpoint)
    response.raise_for_status()
    data = response.json()
    
    context.log.info(f"Successfully extracted {len(data)} decision log records")
    return {"endpoint": endpoint, "data": data}


@op
def extract_ha_hierarchy(context: OpExecutionContext) -> Dict[str, Any]:
    """Extract health authority hierarchy data from PCD API."""
    endpoint = os.getenv("PCD_HA_HIERARCHY_URL", "https://api.pcd.gov.bc.ca/ha-hierarchy")
    context.log.info(f"Extracting health authority hierarchy data from {endpoint}")
    
    response = requests.get(endpoint)
    response.raise_for_status()
    data = response.json()
    
    context.log.info(f"Successfully extracted {len(data)} HA hierarchy records")
    return {"endpoint": endpoint, "data": data}


@op
def extract_hr_records(context: OpExecutionContext) -> Dict[str, Any]:
    """Extract HR records data from PCD API."""
    endpoint = os.getenv("PCD_HR_RECORDS_URL", "https://api.pcd.gov.bc.ca/hr-records")
    context.log.info(f"Extracting HR records data from {endpoint}")
    
    response = requests.get(endpoint)
    response.raise_for_status()
    data = response.json()
    
    context.log.info(f"Successfully extracted {len(data)} HR records")
    return {"endpoint": endpoint, "data": data}


@op
def extract_uppc_budget(context: OpExecutionContext) -> Dict[str, Any]:
    """Extract UPCC budget data from PCD API."""
    endpoint = os.getenv("PCD_UPCC_BUDGET_URL", "https://api.pcd.gov.bc.ca/upcc-budget")
    context.log.info(f"Extracting UPCC budget data from {endpoint}")
    
    response = requests.get(endpoint)
    response.raise_for_status()
    data = response.json()
    
    context.log.info(f"Successfully extracted {len(data)} UPCC budget records")
    return {"endpoint": endpoint, "data": data}


@op
def extract_chc_budget(context: OpExecutionContext) -> Dict[str, Any]:
    """Extract CHC budget data from PCD API."""
    endpoint = os.getenv("PCD_CHC_BUDGET_URL", "https://api.pcd.gov.bc.ca/chc-budget")
    context.log.info(f"Extracting CHC budget data from {endpoint}")
    
    response = requests.get(endpoint)
    response.raise_for_status()
    data = response.json()
    
    context.log.info(f"Successfully extracted {len(data)} CHC budget records")
    return {"endpoint": endpoint, "data": data}


@op
def extract_pcn_budget(context: OpExecutionContext) -> Dict[str, Any]:
    """Extract PCN budget data from PCD API."""
    endpoint = os.getenv("PCD_PCN_BUDGET_URL", "https://api.pcd.gov.bc.ca/pcn-budget")
    context.log.info(f"Extracting PCN budget data from {endpoint}")
    
    response = requests.get(endpoint)
    response.raise_for_status()
    data = response.json()
    
    context.log.info(f"Successfully extracted {len(data)} PCN budget records")
    return {"endpoint": endpoint, "data": data}


@op
def extract_nppcc_budget(context: OpExecutionContext) -> Dict[str, Any]:
    """Extract NPPCC budget data from PCD API."""
    endpoint = os.getenv("PCD_NPPCC_BUDGET_URL", "https://api.pcd.gov.bc.ca/nppcc-budget")
    context.log.info(f"Extracting NPPCC budget data from {endpoint}")
    
    response = requests.get(endpoint)
    response.raise_for_status()
    data = response.json()
    
    context.log.info(f"Successfully extracted {len(data)} NPPCC budget records")
    return {"endpoint": endpoint, "data": data}


@op
def pcd_file_upload(
    context: OpExecutionContext,
    provincial_risk: Dict[str, Any],
    decision_log: Dict[str, Any],
    ha_hierarchy: Dict[str, Any],
    hr_records: Dict[str, Any],
    uppc_budget: Dict[str, Any],
    chc_budget: Dict[str, Any],
    pcn_budget: Dict[str, Any],
    nppcc_budget: Dict[str, Any],
) -> Nothing:
    """Upload and process PCD files using Kubernetes job."""
    context.log.info("Uploading and processing PCD files")
    
    # In a real implementation, this would trigger a Kubernetes job
    job_template = os.getenv("PCD_JOB", "pcd-file-upload-job")
    context.log.info(f"Would run Kubernetes job with template: {job_template}")
    
    # Simulate file upload processing
    context.log.info("All second phase data collected successfully")
    context.log.info("Processing file upload...")
    return Nothing


@op
def etl_notification(context: OpExecutionContext) -> Nothing:
    """Send email notification based on pipeline execution results."""
    context.log.info("Sending ETL completion notification")
    
    # In a real implementation, this would send an email
    recipient = os.getenv("NOTIFICATION_EMAIL", "admin@example.com")
    context.log.info(f"Would send notification email to: {recipient}")
    
    context.log.info("PCD ETL pipeline completed successfully")
    return Nothing


@job(name="pcd-etl")
def pcd_etl_job():
    """ETL pipeline for PCD data with multiple HTTP API calls and Kubernetes job."""
    # Initial checks
    sftp_check = check_pcd_sftp_folder()
    shared_check = check_pcd_shared_folder(sftp_check)
    
    # First extraction phase
    extract_1_start = start_pcd_extract_1(shared_check)
    
    # Parallel extractions in phase 1
    financial_expense = extract_financial_expense(extract_1_start)
    upcc_financial = extract_upcc_financial_reporting(extract_1_start)
    chc_financial = extract_chc_financial_reporting(extract_1_start)
    pcn_financial = extract_pcn_financial_reporting(extract_1_start)
    nppcc_financial = extract_nppcc_financial_reporting(extract_1_start)
    fiscal_dates = extract_fiscal_year_reporting_dates(extract_1_start)
    upcc_pcps = extract_upcc_primary_care_patient_services(extract_1_start)
    chc_pcps = extract_chc_primary_care_patient_services(extract_1_start)
    practitioner_mapping = extract_practitioner_role_mapping(extract_1_start)
    status_tracker = extract_status_tracker(extract_1_start)
    
    # Second extraction phase
    extract_2_start = start_pcd_extract_2(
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
    provincial_risk = extract_provincial_risk_tracking(extract_2_start)
    decision_log = extract_decision_log(extract_2_start)
    ha_hierarchy = extract_ha_hierarchy(extract_2_start)
    hr_records = extract_hr_records(extract_2_start)
    uppc_budget = extract_uppc_budget(extract_2_start)
    chc_budget = extract_chc_budget(extract_2_start)
    pcn_budget = extract_pcn_budget(extract_2_start)
    nppcc_budget = extract_nppcc_budget(extract_2_start)
    
    # File upload and notification
    file_upload = pcd_file_upload(
        provincial_risk,
        decision_log,
        ha_hierarchy,
        hr_records,
        uppc_budget,
        chc_budget,
        pcn_budget,
        nppcc_budget,
    )
    etl_notification(file_upload)


if __name__ == "__main__":
    pcd_etl_job.execute_in_process()