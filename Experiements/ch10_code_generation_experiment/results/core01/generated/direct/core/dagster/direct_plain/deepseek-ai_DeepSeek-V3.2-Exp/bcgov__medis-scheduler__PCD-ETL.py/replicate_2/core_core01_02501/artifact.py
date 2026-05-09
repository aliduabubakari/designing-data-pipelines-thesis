import json
import os
import subprocess
import time
from typing import Dict, Any

import requests
from dagster import Config, OpExecutionContext, job, op, OpDefinition, GraphDefinition
from dagster._core.definitions.decorators.graph_decorator import graph
from dagster._core.execution.context.invocation import build_op_context

# Minimal configuration stubs
class KubernetesJobConfig(Config):
    job_template_file: str = "default_job.yaml"

class HTTPRequestConfig(Config):
    endpoint: str = "http://example.com/api"

class NotificationConfig(Config):
    email_to: str = "admin@example.com"
    email_from: str = "noreply@example.com"
    smtp_server: str = "localhost"

# Resource stubs (in a real scenario these would be defined as resources)
def run_kubernetes_job(job_template_file: str) -> Dict[str, Any]:
    """Stub for running a Kubernetes job."""
    print(f"Running Kubernetes job from template: {job_template_file}")
    # Simulate job execution
    return {"status": "success", "job_id": "simulated_job_123"}

def send_email_notification(subject: str, body: str, config: NotificationConfig) -> bool:
    """Stub for sending email notification."""
    print(f"Sending email to {config.email_to} from {config.email_from}")
    print(f"Subject: {subject}")
    print(f"Body: {body}")
    print(f"SMTP server: {config.smtp_server}")
    return True

# Pipeline steps
@op
def check_pcd_sftp_folder(context: OpExecutionContext, config: KubernetesJobConfig) -> Dict[str, Any]:
    """Check PCD SFTP folder for data availability."""
    context.log.info(f"Checking PCD SFTP folder using job template: {config.job_template_file}")
    result = run_kubernetes_job(config.job_template_file)
    return result

@op
def check_pcd_shared_folder(context: OpExecutionContext, config: KubernetesJobConfig) -> Dict[str, Any]:
    """Check PCD shared folder for data availability."""
    context.log.info(f"Checking PCD shared folder using job template: {config.job_template_file}")
    result = run_kubernetes_job(config.job_template_file)
    return result

@op
def start_pcd_extract_1(context: OpExecutionContext) -> Dict[str, Any]:
    """Start first phase of PCD data extraction."""
    context.log.info("Starting PCD extract phase 1")
    # Since mechanism is unknown, we'll simulate a simple step
    return {"status": "extract_1_started"}

@op
def financial_expense(context: OpExecutionContext, config: HTTPRequestConfig) -> Dict[str, Any]:
    """Extract financial expense data from PCD API."""
    context.log.info(f"Fetching financial expense data from {config.endpoint}")
    response = requests.get(config.endpoint)
    response.raise_for_status()
    return response.json()

@op
def upcc_financial_reportingr(context: OpExecutionContext, config: HTTPRequestConfig) -> Dict[str, Any]:
    """Extract UPCC financial reporting data from PCD API."""
    context.log.info(f"Fetching UPCC financial reporting data from {config.endpoint}")
    response = requests.get(config.endpoint)
    response.raise_for_status()
    return response.json()

@op
def chc_financial_reporting(context: OpExecutionContext, config: HTTPRequestConfig) -> Dict[str, Any]:
    """Extract CHC financial reporting data from PCD API."""
    context.log.info(f"Fetching CHC financial reporting data from {config.endpoint}")
    response = requests.get(config.endpoint)
    response.raise_for_status()
    return response.json()

@op
def pcn_financial_reporting(context: OpExecutionContext, config: HTTPRequestConfig) -> Dict[str, Any]:
    """Extract PCN financial reporting data from PCD API."""
    context.log.info(f"Fetching PCN financial reporting data from {config.endpoint}")
    response = requests.get(config.endpoint)
    response.raise_for_status()
    return response.json()

@op
def nppcc_financial_reporting(context: OpExecutionContext, config: HTTPRequestConfig) -> Dict[str, Any]:
    """Extract NPPCC financial reporting data from PCD API."""
    context.log.info(f"Fetching NPPCC financial reporting data from {config.endpoint}")
    response = requests.get(config.endpoint)
    response.raise_for_status()
    return response.json()

@op
def fiscal_year_reporting_dates(context: OpExecutionContext, config: HTTPRequestConfig) -> Dict[str, Any]:
    """Extract fiscal year reporting dates from PCD API."""
    context.log.info(f"Fetching fiscal year reporting dates from {config.endpoint}")
    response = requests.get(config.endpoint)
    response.raise_for_status()
    return response.json()

@op
def upcc_primary_care_patient_services(context: OpExecutionContext, config: HTTPRequestConfig) -> Dict[str, Any]:
    """Extract UPCC primary care patient services data from PCD API."""
    context.log.info(f"Fetching UPCC primary care patient services data from {config.endpoint}")
    response = requests.get(config.endpoint)
    response.raise_for_status()
    return response.json()

@op
def chc_primary_care_patient_services(context: OpExecutionContext, config: HTTPRequestConfig) -> Dict[str, Any]:
    """Extract CHC primary care patient services data from PCD API."""
    context.log.info(f"Fetching CHC primary care patient services data from {config.endpoint}")
    response = requests.get(config.endpoint)
    response.raise_for_status()
    return response.json()

@op
def practitioner_role_mapping(context: OpExecutionContext, config: HTTPRequestConfig) -> Dict[str, Any]:
    """Extract practitioner role mapping data from PCD API."""
    context.log.info(f"Fetching practitioner role mapping data from {config.endpoint}")
    response = requests.get(config.endpoint)
    response.raise_for_status()
    return response.json()

@op
def status_tracker(context: OpExecutionContext, config: HTTPRequestConfig) -> Dict[str, Any]:
    """Extract status tracker data from PCD API."""
    context.log.info(f"Fetching status tracker data from {config.endpoint}")
    response = requests.get(config.endpoint)
    response.raise_for_status()
    return response.json()

@op
def start_pcd_extract_2(context: OpExecutionContext) -> Dict[str, Any]:
    """Start second phase of PCD data extraction."""
    context.log.info("Starting PCD extract phase 2")
    # Since mechanism is unknown, we'll simulate a simple step
    return {"status": "extract_2_started"}

@op
def hr_records(context: OpExecutionContext, config: HTTPRequestConfig) -> Dict[str, Any]:
    """Extract HR records data from PCD API."""
    context.log.info(f"Fetching HR records data from {config.endpoint}")
    response = requests.get(config.endpoint)
    response.raise_for_status()
    return response.json()

@op
def provincial_risk_tracking(context: OpExecutionContext, config: HTTPRequestConfig) -> Dict[str, Any]:
    """Extract provincial risk tracking data from PCD API."""
    context.log.info(f"Fetching provincial risk tracking data from {config.endpoint}")
    response = requests.get(config.endpoint)
    response.raise_for_status()
    return response.json()

@op
def decision_log(context: OpExecutionContext, config: HTTPRequestConfig) -> Dict[str, Any]:
    """Extract decision log data from PCD API."""
    context.log.info(f"Fetching decision log data from {config.endpoint}")
    response = requests.get(config.endpoint)
    response.raise_for_status()
    return response.json()

@op
def ha_hierarchy(context: OpExecutionContext, config: HTTPRequestConfig) -> Dict[str, Any]:
    """Extract health authority hierarchy data from PCD API."""
    context.log.info(f"Fetching HA hierarchy data from {config.endpoint}")
    response = requests.get(config.endpoint)
    response.raise_for_status()
    return response.json()

@op
def uppc_budget(context: OpExecutionContext, config: HTTPRequestConfig) -> Dict[str, Any]:
    """Extract UPCC budget data from PCD API."""
    context.log.info(f"Fetching UPCC budget data from {config.endpoint}")
    response = requests.get(config.endpoint)
    response.raise_for_status()
    return response.json()

@op
def chc_budget(context: OpExecutionContext, config: HTTPRequestConfig) -> Dict[str, Any]:
    """Extract CHC budget data from PCD API."""
    context.log.info(f"Fetching CHC budget data from {config.endpoint}")
    response = requests.get(config.endpoint)
    response.raise_for_status()
    return response.json()

@op
def pcn_budget(context: OpExecutionContext, config: HTTPRequestConfig) -> Dict[str, Any]:
    """Extract PCN budget data from PCD API."""
    context.log.info(f"Fetching PCN budget data from {config.endpoint}")
    response = requests.get(config.endpoint)
    response.raise_for_status()
    return response.json()

@op
def nppcc_budget(context: OpExecutionContext, config: HTTPRequestConfig) -> Dict[str, Any]:
    """Extract NPPCC budget data from PCD API."""
    context.log.info(f"Fetching NPPCC budget data from {config.endpoint}")
    response = requests.get(config.endpoint)
    response.raise_for_status()
    return response.json()

@op
def pcd_file_upload(context: OpExecutionContext, config: KubernetesJobConfig) -> Dict[str, Any]:
    """Upload and process PCD files using Kubernetes job."""
    context.log.info(f"Uploading PCD files using job template: {config.job_template_file}")
    result = run_kubernetes_job(config.job_template_file)
    return result

@op
def etl_notification(context: OpExecutionContext, config: NotificationConfig, pcd_file_upload_result: Dict[str, Any]) -> bool:
    """Send email notification based on pipeline execution results."""
    subject = "PCD ETL Pipeline Notification"
    body = f"PCD ETL pipeline completed with status: {pcd_file_upload_result.get('status', 'unknown')}"
    success = send_email_notification(subject, body, config)
    context.log.info("ETL notification sent")
    return success

# Define the job with dependencies
@job
def pcd_etl():
    # First two sequential steps
    sftp_result = check_pcd_sftp_folder()
    shared_result = check_pcd_shared_folder(sftp_result)
    
    # Start first extract
    extract1_result = start_pcd_extract_1(shared_result)
    
    # Fan-out: all these steps depend on extract1_result
    status_tracker_result = status_tracker(extract1_result)
    financial_expense_result = financial_expense(extract1_result)
    upcc_financial_reportingr_result = upcc_financial_reportingr(extract1_result)
    chc_financial_reporting_result = chc_financial_reporting(extract1_result)
    pcn_financial_reporting_result = pcn_financial_reporting(extract1_result)
    nppcc_financial_reporting_result = nppcc_financial_reporting(extract1_result)
    fiscal_year_reporting_dates_result = fiscal_year_reporting_dates(extract1_result)
    upcc_primary_care_patient_services_result = upcc_primary_care_patient_services(extract1_result)
    chc_primary_care_patient_services_result = chc_primary_care_patient_services(extract1_result)
    practitioner_role_mapping_result = practitioner_role_mapping(extract1_result)
    
    # Start second extract depends on all fan-out results
    extract2_result = start_pcd_extract_2(
        status_tracker_result,
        financial_expense_result,
        upcc_financial_reportingr_result,
        chc_financial_reporting_result,
        pcn_financial_reporting_result,
        nppcc_financial_reporting_result,
        fiscal_year_reporting_dates_result,
        upcc_primary_care_patient_services_result,
        chc_primary_care_patient_services_result,
        practitioner_role_mapping_result
    )
    
    # Second fan-out depends on extract2_result
    provincial_risk_tracking_result = provincial_risk_tracking(extract2_result)
    decision_log_result = decision_log(extract2_result)
    ha_hierarchy_result = ha_hierarchy(extract2_result)
    hr_records_result = hr_records(extract2_result)
    uppc_budget_result = uppc_budget(extract2_result)
    chc_budget_result = chc_budget(extract2_result)
    pcn_budget_result = pcn_budget(extract2_result)
    nppcc_budget_result = nppcc_budget(extract2_result)
    
    # File upload depends on all second fan-out results
    upload_result = pcd_file_upload(
        provincial_risk_tracking_result,
        decision_log_result,
        ha_hierarchy_result,
        hr_records_result,
        uppc_budget_result,
        chc_budget_result,
        pcn_budget_result,
        nppcc_budget_result
    )
    
    # Final notification depends on upload result
    etl_notification(upload_result)

if __name__ == "__main__":
    # Execute the job locally
    result = pcd_etl.execute_in_process()
    print(f"Job execution result: {result.success}")