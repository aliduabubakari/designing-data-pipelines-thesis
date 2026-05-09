import os
import subprocess
import time
from typing import Dict, Any, List

import requests
from dagster import (
    job,
    op,
    OpExecutionContext,
    Config,
    Field,
    String,
    Bool,
    resource,
    get_dagster_logger,
    Nothing,
)
from dagster._utils import file_relative_path

logger = get_dagster_logger()


# ========== Configurations ==========
class KubernetesJobConfig(Config):
    job_template_file: str = Field(
        description="Path to Kubernetes job template file",
        default="k8s_job_template.yaml",
    )
    namespace: str = Field(
        description="Kubernetes namespace",
        default="default",
    )


class HTTPRequestConfig(Config):
    endpoint: str = Field(
        description="HTTP endpoint URL",
        default="http://localhost:8080/api",
    )
    timeout: int = Field(
        description="Request timeout in seconds",
        default=30,
    )


class EmailNotificationConfig(Config):
    smtp_server: str = Field(
        description="SMTP server hostname",
        default="smtp.gmail.com",
    )
    smtp_port: int = Field(
        description="SMTP server port",
        default=587,
    )
    sender_email: str = Field(
        description="Sender email address",
        default="noreply@example.com",
    )
    recipient_email: str = Field(
        description="Recipient email address",
        default="admin@example.com",
    )
    use_tls: bool = Field(
        description="Use TLS for SMTP",
        default=True,
    )


# ========== Resources ==========
@resource(config_schema={"kubeconfig_path": Field(String, default="~/.kube/config")})
def kubernetes_resource(context):
    """Resource for Kubernetes operations."""
    return {"kubeconfig": context.resource_config["kubeconfig_path"]}


@resource(config_schema={"api_key": Field(String, default="")})
def pcd_api_resource(context):
    """Resource for PCD API operations."""
    return {"api_key": context.resource_config["api_key"]}


@resource(config_schema=EmailNotificationConfig.to_config_schema())
def email_resource(context):
    """Resource for email notifications."""
    return context.resource_config


# ========== Helper Functions ==========
def run_kubernetes_job(job_template_file: str, namespace: str = "default") -> bool:
    """Run a Kubernetes job from a template file."""
    try:
        # In a real implementation, you would use kubernetes client library
        # For this example, we'll simulate with a simple command
        cmd = ["kubectl", "apply", "-f", job_template_file, "-n", namespace]
        result = subprocess.run(cmd, capture_output=True, text=True, check=True)
        logger.info(f"Kubernetes job executed: {result.stdout}")
        return True
    except subprocess.CalledProcessError as e:
        logger.error(f"Kubernetes job failed: {e.stderr}")
        return False
    except Exception as e:
        logger.error(f"Error running Kubernetes job: {e}")
        return False


def make_http_request(endpoint: str, timeout: int = 30) -> Dict[str, Any]:
    """Make an HTTP request to the specified endpoint."""
    try:
        response = requests.get(endpoint, timeout=timeout)
        response.raise_for_status()
        logger.info(f"HTTP request to {endpoint} succeeded with status {response.status_code}")
        return {"status_code": response.status_code, "data": response.json()}
    except requests.exceptions.RequestException as e:
        logger.error(f"HTTP request to {endpoint} failed: {e}")
        return {"status_code": 500, "error": str(e)}


def send_email_notification(
    smtp_server: str,
    smtp_port: int,
    sender_email: str,
    recipient_email: str,
    use_tls: bool,
    subject: str,
    body: str,
    success: bool,
) -> bool:
    """Send email notification."""
    try:
        # In a real implementation, you would use smtplib
        # For this example, we'll just log the notification
        status = "SUCCESS" if success else "FAILURE"
        logger.info(
            f"Email notification sent: From={sender_email}, To={recipient_email}, "
            f"Subject={subject}, Status={status}"
        )
        logger.info(f"Email body: {body}")
        return True
    except Exception as e:
        logger.error(f"Failed to send email notification: {e}")
        return False


# ========== Operations ==========
@op
def check_pcd_sftp_folder(context: OpExecutionContext, config: KubernetesJobConfig) -> bool:
    """Check PCD SFTP folder for data availability."""
    logger.info("Checking PCD SFTP folder...")
    success = run_kubernetes_job(config.job_template_file, config.namespace)
    context.log.info(f"PCD SFTP folder check {'succeeded' if success else 'failed'}")
    return success


@op
def check_pcd_shared_folder(context: OpExecutionContext, config: KubernetesJobConfig) -> bool:
    """Check PCD shared folder for data availability."""
    logger.info("Checking PCD shared folder...")
    success = run_kubernetes_job(config.job_template_file, config.namespace)
    context.log.info(f"PCD shared folder check {'succeeded' if success else 'failed'}")
    return success


@op
def start_pcd_extract_1(context: OpExecutionContext) -> Dict[str, Any]:
    """Start first phase of PCD data extraction."""
    logger.info("Starting PCD extract phase 1...")
    # Since mechanism is unknown, we'll simulate a simple operation
    time.sleep(1)  # Simulate some work
    return {"phase": 1, "status": "started", "timestamp": time.time()}


@op
def financial_expense(context: OpExecutionContext, config: HTTPRequestConfig) -> Dict[str, Any]:
    """Extract financial expense data from PCD API."""
    logger.info("Extracting financial expense data...")
    return make_http_request(config.endpoint, config.timeout)


@op
def upcc_financial_reporting(context: OpExecutionContext, config: HTTPRequestConfig) -> Dict[str, Any]:
    """Extract UPCC financial reporting data from PCD API."""
    logger.info("Extracting UPCC financial reporting data...")
    return make_http_request(config.endpoint, config.timeout)


@op
def chc_financial_reporting(context: OpExecutionContext, config: HTTPRequestConfig) -> Dict[str, Any]:
    """Extract CHC financial reporting data from PCD API."""
    logger.info("Extracting CHC financial reporting data...")
    return make_http_request(config.endpoint, config.timeout)


@op
def pcn_financial_reporting(context: OpExecutionContext, config: HTTPRequestConfig) -> Dict[str, Any]:
    """Extract PCN financial reporting data from PCD API."""
    logger.info("Extracting PCN financial reporting data...")
    return make_http_request(config.endpoint, config.timeout)


@op
def nppcc_financial_reporting(context: OpExecutionContext, config: HTTPRequestConfig) -> Dict[str, Any]:
    """Extract NPPCC financial reporting data from PCD API."""
    logger.info("Extracting NPPCC financial reporting data...")
    return make_http_request(config.endpoint, config.timeout)


@op
def fiscal_year_reporting_dates(context: OpExecutionContext, config: HTTPRequestConfig) -> Dict[str, Any]:
    """Extract fiscal year reporting dates from PCD API."""
    logger.info("Extracting fiscal year reporting dates...")
    return make_http_request(config.endpoint, config.timeout)


@op
def upcc_primary_care_patient_services(context: OpExecutionContext, config: HTTPRequestConfig) -> Dict[str, Any]:
    """Extract UPCC primary care patient services data from PCD API."""
    logger.info("Extracting UPCC primary care patient services data...")
    return make_http_request(config.endpoint, config.timeout)


@op
def chc_primary_care_patient_services(context: OpExecutionContext, config: HTTPRequestConfig) -> Dict[str, Any]:
    """Extract CHC primary care patient services data from PCD API."""
    logger.info("Extracting CHC primary care patient services data...")
    return make_http_request(config.endpoint, config.timeout)


@op
def practitioner_role_mapping(context: OpExecutionContext, config: HTTPRequestConfig) -> Dict[str, Any]:
    """Extract practitioner role mapping data from PCD API."""
    logger.info("Extracting practitioner role mapping data...")
    return make_http_request(config.endpoint, config.timeout)


@op
def status_tracker(context: OpExecutionContext, config: HTTPRequestConfig) -> Dict[str, Any]:
    """Extract status tracker data from PCD API."""
    logger.info("Extracting status tracker data...")
    return make_http_request(config.endpoint, config.timeout)


@op
def start_pcd_extract_2(
    context: OpExecutionContext,
    status_tracker_result: Dict[str, Any],
    financial_expense_result: Dict[str, Any],
    upcc_financial_reporting_result: Dict[str, Any],
    chc_financial_reporting_result: Dict[str, Any],
    pcn_financial_reporting_result: Dict[str, Any],
    nppcc_financial_reporting_result: Dict[str, Any],
    fiscal_year_reporting_dates_result: Dict[str, Any],
    upcc_primary_care_patient_services_result: Dict[str, Any],
    chc_primary_care_patient_services_result: Dict[str, Any],
    practitioner_role_mapping_result: Dict[str, Any],
) -> Dict[str, Any]:
    """Start second phase of PCD data extraction."""
    logger.info("Starting PCD extract phase 2...")
    # Check if all inputs have successful status codes
    all_results = [
        status_tracker_result,
        financial_expense_result,
        upcc_financial_reporting_result,
        chc_financial_reporting_result,
        pcn_financial_reporting_result,
        nppcc_financial_reporting_result,
        fiscal_year_reporting_dates_result,
        upcc_primary_care_patient_services_result,
        chc_primary_care_patient_services_result,
        practitioner_role_mapping_result,
    ]
    
    all_successful = all(result.get("status_code", 500) == 200 for result in all_results)
    
    if all_successful:
        context.log.info("All phase 1 extractions successful, starting phase 2...")
        time.sleep(1)  # Simulate some work
        return {"phase": 2, "status": "started", "timestamp": time.time()}
    else:
        context.log.error("Some phase 1 extractions failed, cannot start phase 2")
        return {"phase": 2, "status": "failed", "timestamp": time.time()}


@op
def hr_records(context: OpExecutionContext, config: HTTPRequestConfig) -> Dict[str, Any]:
    """Extract HR records data from PCD API."""
    logger.info("Extracting HR records data...")
    return make_http_request(config.endpoint, config.timeout)


@op
def provincial_risk_tracking(context: OpExecutionContext, config: HTTPRequestConfig) -> Dict[str, Any]:
    """Extract provincial risk tracking data from PCD API."""
    logger.info("Extracting provincial risk tracking data...")
    return make_http_request(config.endpoint, config.timeout)


@op
def decision_log(context: OpExecutionContext, config: HTTPRequestConfig) -> Dict[str, Any]:
    """Extract decision log data from PCD API."""
    logger.info("Extracting decision log data...")
    return make_http_request(config.endpoint, config.timeout)


@op
def ha_hierarchy(context: OpExecutionContext, config: HTTPRequestConfig) -> Dict[str, Any]:
    """Extract health authority hierarchy data from PCD API."""
    logger.info("Extracting health authority hierarchy data...")
    return make_http_request(config.endpoint, config.timeout)


@op
def uppc_budget(context: OpExecutionContext, config: HTTPRequestConfig) -> Dict[str, Any]:
    """Extract UPCC budget data from PCD API."""
    logger.info("Extracting UPCC budget data...")
    return make_http_request(config.endpoint, config.timeout)


@op
def chc_budget(context: OpExecutionContext, config: HTTPRequestConfig) -> Dict[str, Any]:
    """Extract CHC budget data from PCD API."""
    logger.info("Extracting CHC budget data...")
    return make_http_request(config.endpoint, config.timeout)


@op
def pcn_budget(context: OpExecutionContext, config: HTTPRequestConfig) -> Dict[str, Any]:
    """Extract PCN budget data from PCD API."""
    logger.info("Extracting PCN budget data...")
    return make_http_request(config.endpoint, config.timeout)


@op
def nppcc_budget(context: OpExecutionContext, config: HTTPRequestConfig) -> Dict[str, Any]:
    """Extract NPPCC budget data from PCD API."""
    logger.info("Extracting NPPCC budget data...")
    return make_http_request(config.endpoint, config.timeout)


@op
def pcd_file_upload(
    context: OpExecutionContext,
    config: KubernetesJobConfig,
    provincial_risk_tracking_result: Dict[str, Any],
    decision_log_result: Dict[str, Any],
    ha_hierarchy_result: Dict[str, Any],
    hr_records_result: Dict[str, Any],
    uppc_budget_result: Dict[str, Any],
    chc_budget_result: Dict[str, Any],
    pcn_budget_result: Dict[str, Any],
    nppcc_budget_result: Dict[str, Any],
) -> bool:
    """Upload and process PCD files using Kubernetes job."""
    logger.info("Uploading and processing PCD files...")
    
    # Check if all inputs have successful status codes
    all_results = [
        provincial_risk_tracking_result,
        decision_log_result,
        ha_hierarchy_result,
        hr_records_result,
        uppc_budget_result,
        chc_budget_result,
        pcn_budget_result,
        nppcc_budget_result,
    ]
    
    all_successful = all(result.get("status_code", 500) == 200 for result in all_results)
    
    if not all_successful:
        context.log.error("Some phase 2 extractions failed, cannot upload files")
        return False
    
    success = run_kubernetes_job(config.job_template_file, config.namespace)
    context.log.info(f"PCD file upload {'succeeded' if success else 'failed'}")
    return success


@op
def etl_notification(
    context: OpExecutionContext,
    email_config: EmailNotificationConfig,
    sftp_check_result: bool,
    shared_folder_check_result: bool,
    file_upload_result: bool,
) -> None:
    """Send email notification based on pipeline execution results."""
    logger.info("Sending ETL notification...")
    
    # Determine overall pipeline success
    overall_success = all([sftp_check_result, shared_folder_check_result, file_upload_result])
    
    subject = f"PCD ETL Pipeline {'SUCCESS' if overall_success else 'FAILURE'}"
    body = f"""
PCD ETL Pipeline Execution Results:
- SFTP Folder Check: {'SUCCESS' if sftp_check_result else 'FAILURE'}
- Shared Folder Check: {'SUCCESS' if shared_folder_check_result else 'FAILURE'}
- File Upload: {'SUCCESS' if file_upload_result else 'FAILURE'}
- Overall Status: {'SUCCESS' if overall_success else 'FAILURE'}

Timestamp: {time.strftime('%Y-%m-%d %H:%M:%S')}
    """
    
    send_email_notification(
        smtp_server=email_config.smtp_server,
        smtp_port=email_config.smtp_port,
        sender_email=email_config.sender_email,
        recipient_email=email_config.recipient_email,
        use_tls=email_config.use_tls,
        subject=subject,
        body=body,
        success=overall_success,
    )


# ========== Job Definition ==========
@job
def pcd_etl():
    """PCD ETL pipeline with multiple HTTP API calls and Kubernetes job."""
    # Phase 1: Initial checks and first extraction
    sftp_check = check_pcd_sftp_folder()
    shared_folder_check = check_pcd_shared_folder()
    extract_phase1 = start_pcd_extract_1()
    
    # Phase 1 extractions (fan-out)
    status_tracker_result = status_tracker()
    financial_expense_result = financial_expense()
    upcc_financial_reporting_result = upcc_financial_reporting()
    chc_financial_reporting_result = chc_financial_reporting()
    pcn_financial_reporting_result = pcn_financial_reporting()
    nppcc_financial_reporting_result = nppcc_financial_reporting()
    fiscal_year_reporting_dates_result = fiscal_year_reporting_dates()
    upcc_primary_care_patient_services_result = upcc_primary_care_patient_services()
    chc_primary_care_patient_services_result = chc_primary_care_patient_services()
    practitioner_role_mapping_result = practitioner_role_mapping()
    
    # Set dependencies for phase 1
    extract_phase1.set_upstream(sftp_check)
    extract_phase1.set_upstream(shared_folder_check)
    
    status_tracker_result.set_upstream(extract_phase1)
    financial_expense_result.set_upstream(extract_phase1)
    upcc_financial_reporting_result.set_upstream(extract_phase1)
    chc_financial_reporting_result.set_upstream(extract_phase1)
    pcn_financial_reporting_result.set_upstream(extract_phase1)
    nppcc_financial_reporting_result.set_upstream(extract_phase1)
    fiscal_year_reporting_dates_result.set_upstream(extract_phase1)
    upcc_primary_care_patient_services_result.set_upstream(extract_phase1)
    chc_primary_care_patient_services_result.set_upstream(extract_phase1)
    practitioner_role_mapping_result.set_upstream(extract_phase1)
    
    # Phase 2: Second extraction (fan-in)
    extract_phase2 = start_pcd_extract_2(
        status_tracker_result=status_tracker_result,
        financial_expense_result=financial_expense_result,
        upcc_financial_reporting_result=upcc_financial_reporting_result,
        chc_financial_reporting_result=chc_financial_reporting_result,
        pcn_financial_reporting_result=pcn_financial_reporting_result,
        nppcc_financial_reporting_result=nppcc_financial_reporting_result,
        fiscal_year_reporting_dates_result=fiscal_year_reporting_dates_result,
        upcc_primary_care_patient_services_result=upcc_primary_care_patient_services_result,
        chc_primary_care_patient_services_result=chc_primary_care_patient_services_result,
        practitioner_role_mapping_result=practitioner_role_mapping_result,
    )
    
    # Phase 2 extractions (fan-out)
    hr_records_result = hr_records()
    provincial_risk_tracking_result = provincial_risk_tracking()
    decision_log_result = decision_log()
    ha_hierarchy_result = ha_hierarchy()
    uppc_budget_result = uppc_budget()
    chc_budget_result = chc_budget()
    pcn_budget_result = pcn_budget()
    nppcc_budget_result = nppcc_budget()
    
    # Set dependencies for phase 2
    hr_records_result.set_upstream(extract_phase2)
    provincial_risk_tracking_result.set_upstream(extract_phase2)
    decision_log_result.set_upstream(extract_phase2)
    ha_hierarchy_result.set_upstream(extract_phase2)
    uppc_budget_result.set_upstream(extract_phase2)
    chc_budget_result.set_upstream(extract_phase2)
    pcn_budget_result.set_upstream(extract_phase2)
    nppcc_budget_result.set_upstream(extract_phase2)
    
    # Final file upload (fan-in)
    file_upload = pcd_file_upload(
        provincial_risk_tracking_result=provincial_risk_tracking_result,
        decision_log_result=decision_log_result,
        ha_hierarchy_result=ha_hierarchy_result,
        hr_records_result=hr_records_result,
        uppc_budget_result=uppc_budget_result,
        chc_budget_result=chc_budget_result,
        pcn_budget_result=pcn_budget_result,
        nppcc_budget_result=nppcc_budget_result,
    )
    
    # Final notification
    etl_notification(
        sftp_check_result=sftp_check,
        shared_folder_check_result=shared_folder_check,
        file_upload_result=file_upload,
    )


# ========== Main Execution ==========
if __name__ == "__main__":
    # Example configuration for local execution
    result = pcd_etl.execute_in_process(
        run_config={
            "ops": {
                "check_pcd_sftp_folder": {
                    "config": {"job_template_file": "pcd_emtysftp_job.yaml"}
                },
                "check_pcd_shared_folder": {
                    "config": {"job_template_file": "pcd_emtydir_job.yaml"}
                },
                "financial_expense": {
                    "config": {"endpoint": "http://pcd-api.example.com/financial-expense"}
                },
                "upcc_financial_reporting": {
                    "config": {"endpoint": "http://pcd-api.example.com/upcc-financial-reporting"}
                },
                "chc_financial_reporting": {
                    "config": {"endpoint": "http://pcd-api.example.com/chc-financial-reporting"}
                },
                "pcn_financial_reporting": {
                    "config": {"endpoint": "http://pcd-api.example.com/pcn-financial-reporting"}
                },
                "nppcc_financial_reporting": {
                    "config": {"endpoint": "http://pcd-api.example.com/nppcc-financial-reporting"}
                },
                "fiscal_year_reporting_dates": {
                    "config": {"endpoint": "http://pcd-api.example.com/fiscal-year-dates"}
                },
                "upcc_primary_care_patient_services": {
                    "config": {"endpoint": "http://pcd-api.example.com/upcc-pcps"}
                },
                "chc_primary_care_patient_services": {
                    "config": {"endpoint": "http://pcd-api.example.com/chc-pcps"}
                },
                "practitioner_role_mapping": {
                    "config": {"endpoint": "http://pcd-api.example.com/practitioner-role-mapping"}
                },
                "status_tracker": {
                    "config": {"endpoint": "http://pcd-api.example.com/status-tracker"}
                },
                "hr_records": {
                    "config": {"endpoint": "http://pcd-api.example.com/hr-records"}
                },
                "provincial_risk_tracking": {
                    "config": {"endpoint": "http://pcd-api.example.com/provincial-risk-tracking"}
                },
                "decision_log": {
                    "config": {"endpoint": "http://pcd-api.example.com/decision-log"}
                },
                "ha_hierarchy": {
                    "config": {"endpoint": "http://pcd-api.example.com/ha-hierarchy"}
                },
                "uppc_budget": {
                    "config": {"endpoint": "http://pcd-api.example.com/upcc-budget"}
                },
                "chc_budget": {
                    "config": {"endpoint": "http://pcd-api.example.com/chc-budget"}
                },
                "pcn_budget": {
                    "config": {"endpoint": "http://pcd-api.example.com/pcn-budget"}
                },
                "nppcc_budget": {
                    "config": {"endpoint": "http://pcd-api.example.com/nppcc-budget"}
                },
                "pcd_file_upload": {
                    "config": {"job_template_file": "pcd_job.yaml"}
                },
                "etl_notification": {
                    "config": {
                        "smtp_server": "smtp.gmail.com",
                        "smtp_port": 587,
                        "sender_email": "noreply@example.com",
                        "recipient_email": "admin@example.com",
                        "use_tls": True,
                    }
                },
            }
        }
    )