import os
from typing import Dict, Any

import requests
from dagster import (
    op,
    job,
    In,
    Out,
    Nothing,
    OpExecutionContext,
    configured,
    resource,
)


@resource
class kubernetes_client:
    """Stub for Kubernetes client resource."""
    def __init__(self, config: Dict[str, Any]):
        self.config = config

    def run_job(self, job_template_file: str) -> Dict[str, Any]:
        """Run a Kubernetes job from template."""
        # Stub implementation - would use kubernetes client in real scenario
        return {"status": "completed", "job": job_template_file}


@resource
class email_client:
    """Stub for email client resource."""
    def __init__(self, config: Dict[str, Any]):
        self.config = config

    def send_notification(self, subject: str, body: str) -> None:
        """Send email notification."""
        # Stub implementation - would use email client in real scenario
        print(f"Email sent: {subject}\n{body}")


@op(required_resource_keys={"kubernetes_client"})
def check_pcd_sftp_folder(context: OpExecutionContext) -> Nothing:
    """Check PCD SFTP folder for data availability."""
    context.log.info("Checking PCD SFTP folder")
    job_template = context.op_config.get("job_template_file", "pcd_emtysftp_job")
    result = context.resources.kubernetes_client.run_job(job_template)
    context.log.info(f"SFTP folder check completed: {result}")


@op(required_resource_keys={"kubernetes_client"})
def check_pcd_shared_folder(context: OpExecutionContext) -> Nothing:
    """Check PCD shared folder for data availability."""
    context.log.info("Checking PCD shared folder")
    job_template = context.op_config.get("job_template_file", "pcd_emtydir_job")
    result = context.resources.kubernetes_client.run_job(job_template)
    context.log.info(f"Shared folder check completed: {result}")


@op
def start_pcd_extract_1(context: OpExecutionContext) -> Nothing:
    """Start first phase of PCD data extraction."""
    context.log.info("Starting PCD Extract Phase 1")


@op
def start_pcd_extract_2(context: OpExecutionContext) -> Nothing:
    """Start second phase of PCD data extraction."""
    context.log.info("Starting PCD Extract Phase 2")


@op
def extract_financial_expense(context: OpExecutionContext) -> Nothing:
    """Extract financial expense data from PCD API."""
    endpoint = context.op_config.get("endpoint", "http://api.pcd/financial-expense")
    context.log.info(f"Extracting financial expense data from {endpoint}")
    response = requests.get(endpoint)
    response.raise_for_status()
    context.log.info(f"Extracted {len(response.json())} records")


@op
def extract_upcc_financial_reporting(context: OpExecutionContext) -> Nothing:
    """Extract UPCC financial reporting data from PCD API."""
    endpoint = context.op_config.get("endpoint", "http://api.pcd/upcc-financial-reporting")
    context.log.info(f"Extracting UPCC financial reporting from {endpoint}")
    response = requests.get(endpoint)
    response.raise_for_status()
    context.log.info(f"Extracted {len(response.json())} records")


@op
def extract_chc_financial_reporting(context: OpExecutionContext) -> Nothing:
    """Extract CHC financial reporting data from PCD API."""
    endpoint = context.op_config.get("endpoint", "http://api.pcd/chc-financial-reporting")
    context.log.info(f"Extracting CHC financial reporting from {endpoint}")
    response = requests.get(endpoint)
    response.raise_for_status()
    context.log.info(f"Extracted {len(response.json())} records")


@op
def extract_pcn_financial_reporting(context: OpExecutionContext) -> Nothing:
    """Extract PCN financial reporting data from PCD API."""
    endpoint = context.op_config.get("endpoint", "http://api.pcd/pcn-financial-reporting")
    context.log.info(f"Extracting PCN financial reporting from {endpoint}")
    response = requests.get(endpoint)
    response.raise_for_status()
    context.log.info(f"Extracted {len(response.json())} records")


@op
def extract_nppcc_financial_reporting(context: OpExecutionContext) -> Nothing:
    """Extract NPPCC financial reporting data from PCD API."""
    endpoint = context.op_config.get("endpoint", "http://api.pcd/nppcc-financial-reporting")
    context.log.info(f"Extracting NPPCC financial reporting from {endpoint}")
    response = requests.get(endpoint)
    response.raise_for_status()
    context.log.info(f"Extracted {len(response.json())} records")


@op
def extract_fiscal_year_reporting_dates(context: OpExecutionContext) -> Nothing:
    """Extract fiscal year reporting dates from PCD API."""
    endpoint = context.op_config.get("endpoint", "http://api.pcd/fiscal-year-dates")
    context.log.info(f"Extracting fiscal year dates from {endpoint}")
    response = requests.get(endpoint)
    response.raise_for_status()
    context.log.info(f"Extracted {len(response.json())} records")


@op
def extract_upcc_primary_care_patient_services(context: OpExecutionContext) -> Nothing:
    """Extract UPCC primary care patient services data from PCD API."""
    endpoint = context.op_config.get("endpoint", "http://api.pcd/upcc-pcps")
    context.log.info(f"Extracting UPCC PCPS from {endpoint}")
    response = requests.get(endpoint)
    response.raise_for_status()
    context.log.info(f"Extracted {len(response.json())} records")


@op
def extract_chc_primary_care_patient_services(context: OpExecutionContext) -> Nothing:
    """Extract CHC primary care patient services data from PCD API."""
    endpoint = context.op_config.get("endpoint", "http://api.pcd/chc-pcps")
    context.log.info(f"Extracting CHC PCPS from {endpoint}")
    response = requests.get(endpoint)
    response.raise_for_status()
    context.log.info(f"Extracted {len(response.json())} records")


@op
def extract_practitioner_role_mapping(context: OpExecutionContext) -> Nothing:
    """Extract practitioner role mapping data from PCD API."""
    endpoint = context.op_config.get("endpoint", "http://api.pcd/practitioner-role-mapping")
    context.log.info(f"Extracting practitioner role mapping from {endpoint}")
    response = requests.get(endpoint)
    response.raise_for_status()
    context.log.info(f"Extracted {len(response.json())} records")


@op
def extract_status_tracker(context: OpExecutionContext) -> Nothing:
    """Extract status tracker data from PCD API."""
    endpoint = context.op_config.get("endpoint", "http://api.pcd/status-tracker")
    context.log.info(f"Extracting status tracker from {endpoint}")
    response = requests.get(endpoint)
    response.raise_for_status()
    context.log.info(f"Extracted {len(response.json())} records")


@op
def extract_hr_records(context: OpExecutionContext) -> Nothing:
    """Extract HR records data from PCD API."""
    endpoint = context.op_config.get("endpoint", "http://api.pcd/hr-records")
    context.log.info(f"Extracting HR records from {endpoint}")
    response = requests.get(endpoint)
    response.raise_for_status()
    context.log.info(f"Extracted {len(response.json())} records")


@op
def extract_provincial_risk_tracking(context: OpExecutionContext) -> Nothing:
    """Extract provincial risk tracking data from PCD API."""
    endpoint = context.op_config.get("endpoint", "http://api.pcd/provincial-risk-tracking")
    context.log.info(f"Extracting provincial risk tracking from {endpoint}")
    response = requests.get(endpoint)
    response.raise_for_status()
    context.log.info(f"Extracted {len(response.json())} records")


@op
def extract_decision_log(context: OpExecutionContext) -> Nothing:
    """Extract decision log data from PCD API."""
    endpoint = context.op_config.get("endpoint", "http://api.pcd/decision-log")
    context.log.info(f"Extracting decision log from {endpoint}")
    response = requests.get(endpoint)
    response.raise_for_status()
    context.log.info(f"Extracted {len(response.json())} records")


@op
def extract_ha_hierarchy(context: OpExecutionContext) -> Nothing:
    """Extract health authority hierarchy data from PCD API."""
    endpoint = context.op_config.get("endpoint", "http://api.pcd/ha-hierarchy")
    context.log.info(f"Extracting HA hierarchy from {endpoint}")
    response = requests.get(endpoint)
    response.raise_for_status()
    context.log.info(f"Extracted {len(response.json())} records")


@op
def extract_uppc_budget(context: OpExecutionContext) -> Nothing:
    """Extract UPCC budget data from PCD API."""
    endpoint = context.op_config.get("endpoint", "http://api.pcd/uppc-budget")
    context.log.info(f"Extracting UPPC budget from {endpoint}")
    response = requests.get(endpoint)
    response.raise_for_status()
    context.log.info(f"Extracted {len(response.json())} records")


@op
def extract_chc_budget(context: OpExecutionContext) -> Nothing:
    """Extract CHC budget data from PCD API."""
    endpoint = context.op_config.get("endpoint", "http://api.pcd/chc-budget")
    context.log.info(f"Extracting CHC budget from {endpoint}")
    response = requests.get(endpoint)
    response.raise_for_status()
    context.log.info(f"Extracted {len(response.json())} records")


@op
def extract_pcn_budget(context: OpExecutionContext) -> Nothing:
    """Extract PCN budget data from PCD API."""
    endpoint = context.op_config.get("endpoint", "http://api.pcd/pcn-budget")
    context.log.info(f"Extracting PCN budget from {endpoint}")
    response = requests.get(endpoint)
    response.raise_for_status()
    context.log.info(f"Extracted {len(response.json())} records")


@op
def extract_nppcc_budget(context: OpExecutionContext) -> Nothing:
    """Extract NPPCC budget data from PCD API."""
    endpoint = context.op_config.get("endpoint", "http://api.pcd/nppcc-budget")
    context.log.info(f"Extracting NPPCC budget from {endpoint}")
    response = requests.get(endpoint)
    response.raise_for_status()
    context.log.info(f"Extracted {len(response.json())} records")


@op(required_resource_keys={"kubernetes_client"})
def pcd_file_upload(context: OpExecutionContext) -> Nothing:
    """Upload and process PCD files using Kubernetes job."""
    context.log.info("Starting PCD file upload and processing")
    job_template = context.op_config.get("job_template_file", "pcd_job")
    result = context.resources.kubernetes_client.run_job(job_template)
    context.log.info(f"PCD file upload completed: {result}")


@op(required_resource_keys={"email_client"})
def etl_notification(context: OpExecutionContext) -> Nothing:
    """Send email notification based on pipeline execution results."""
    context.log.info("Sending ETL completion notification")
    subject = "PCD ETL Pipeline Completed Successfully"
    body = "The PCD ETL pipeline has completed successfully. All data has been extracted and processed."
    context.resources.email_client.send_notification(subject, body)
    context.log.info("ETL notification sent")


@job(
    resource_defs={
        "kubernetes_client": kubernetes_client.configured({}),
        "email_client": email_client.configured({}),
    }
)
def pcd_etl_job():
    """PCD ETL pipeline with fan-out/fan-in pattern."""
    # Initial folder checks
    sftp_check = check_pcd_sftp_folder()
    shared_check = check_pcd_shared_folder(sftp_check)
    
    # First extraction phase
    extract_1 = start_pcd_extract_1(shared_check)
    
    # Fan out to multiple API extractions
    status_tracker = extract_status_tracker(extract_1)
    financial_expense = extract_financial_expense(extract_1)
    upcc_financial = extract_upcc_financial_reporting(extract_1)
    chc_financial = extract_chc_financial_reporting(extract_1)
    pcn_financial = extract_pcn_financial_reporting(extract_1)
    nppcc_financial = extract_nppcc_financial_reporting(extract_1)
    fiscal_dates = extract_fiscal_year_reporting_dates(extract_1)
    upcc_pcps = extract_upcc_primary_care_patient_services(extract_1)
    chc_pcps = extract_chc_primary_care_patient_services(extract_1)
    practitioner_mapping = extract_practitioner_role_mapping(extract_1)
    
    # Fan in to second extraction phase
    extract_2 = start_pcd_extract_2(
        status_tracker,
        financial_expense,
        upcc_financial,
        chc_financial,
        pcn_financial,
        nppcc_financial,
        fiscal_dates,
        upcc_pcps,
        chc_pcps,
        practitioner_mapping,
    )
    
    # Fan out to second set of API extractions
    provincial_risk = extract_provincial_risk_tracking(extract_2)
    decision_log = extract_decision_log(extract_2)
    ha_hierarchy = extract_ha_hierarchy(extract_2)
    hr_records = extract_hr_records(extract_2)
    uppc_budget = extract_uppc_budget(extract_2)
    chc_budget = extract_chc_budget(extract_2)
    pcn_budget = extract_pcn_budget(extract_2)
    nppcc_budget = extract_nppcc_budget(extract_2)
    
    # Fan in to file upload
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
    
    # Final notification
    etl_notification(file_upload)


if __name__ == "__main__":
    pcd_etl_job.execute_in_process()