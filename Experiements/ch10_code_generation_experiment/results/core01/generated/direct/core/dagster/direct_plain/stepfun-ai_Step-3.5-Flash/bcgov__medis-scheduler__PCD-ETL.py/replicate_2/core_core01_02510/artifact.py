from dagster import op, job, In, Out, List, Any, Config, String, Field
import requests
import subprocess
import smtplib
from email.mime.text import MIMEText
import time
import os

# Kubernetes job submission stub (would use k8s client in production)
def submit_k8s_job(job_template_file: str) -> bool:
    """Stub for Kubernetes job submission"""
    print(f"Submitting Kubernetes job from template: {job_template_file}")
    return True

# HTTP request op with configurable endpoint
@op(config_schema={"endpoint": Field(String)})
def http_request(context, endpoint: str) -> dict:
    """Perform HTTP request to configured endpoint"""
    context.log.info(f"Making HTTP request to: {endpoint}")
    try:
        response = requests.get(endpoint, timeout=30)
        response.raise_for_status()
        return response.json()
    except Exception as e:
        context.log.error(f"HTTP request failed: {e}")
        raise

# Kubernetes job ops with configurable template
@op(config_schema={"job_template_file": Field(String)})
def k8s_job_op(context, job_template_file: str) -> bool:
    """Run Kubernetes job from template file"""
    context.log.info(f"Running Kubernetes job: {job_template_file}")
    success = submit_k8s_job(job_template_file)
    if not success:
        raise Exception(f"Kubernetes job failed: {job_template_file}")
    return success

# Wait/poll op for condition checking
@op
def wait_poll(context, check_op_result: Any, max_attempts: int = 30, interval: int = 10) -> bool:
    """Poll until condition is met (stub implementation)"""
    context.log.info("Starting wait/poll loop")
    for attempt in range(max_attempts):
        context.log.info(f"Poll attempt {attempt + 1}/{max_attempts}")
        # In production, would check actual condition
        time.sleep(interval)
        if attempt >= 2:  # Simulate condition met after 3 attempts
            context.log.info("Condition met")
            return True
    raise Exception("Max poll attempts reached without condition met")

# Notification op (email)
@op(config_schema={
    "smtp_host": Field(String),
    "smtp_port": Field(int),
    "sender": Field(String),
    "recipients": Field(String),
    "subject_prefix": Field(String, is_required=False, default_value="PCD ETL")
})
def send_notification(context, pipeline_result: Any, success: bool) -> None:
    """Send email notification based on pipeline execution results"""
    config = context.op_config
    status = "SUCCESS" if success else "FAILED"
    
    subject = f"{config['subject_prefix']} - {status}"
    body = f"PCD ETL Pipeline execution completed with status: {status}\n\n"
    body += f"Result: {pipeline_result}"
    
    msg = MIMEText(body)
    msg['Subject'] = subject
    msg['From'] = config['sender']
    msg['To'] = config['recipients']
    
    try:
        with smtplib.SMTP(config['smtp_host'], config['smtp_port']) as server:
            server.send_message(msg)
        context.log.info(f"Notification email sent to: {config['recipients']}")
    except Exception as e:
        context.log.error(f"Failed to send notification: {e}")
        raise

# Pipeline steps
@op
def check_pcd_sftp_folder(context) -> bool:
    """Check PCD SFTP folder for data availability"""
    context.log.info("Checking PCD SFTP folder")
    # In production, would check SFTP
    return True

@op
def check_pcd_shared_folder(context, sftp_check: bool) -> bool:
    """Check PCD shared folder for data availability"""
    context.log.info("Checking PCD shared folder")
    if not sftp_check:
        raise Exception("SFTP check failed, aborting shared folder check")
    return True

@op
def start_pcd_extract_1(context, shared_folder_check: bool) -> dict:
    """Start first phase of PCD data extraction"""
    context.log.info("Starting PCD Extract Phase 1")
    if not shared_folder_check:
        raise Exception("Shared folder check failed")
    return {"phase": 1, "status": "started"}

@op
def start_pcd_extract_2(context, *extract1_results: Any) -> dict:
    """Start second phase of PCD data extraction (waits for all phase 1 results)"""
    context.log.info(f"Starting PCD Extract Phase 2 after {len(extract1_results)} phase 1 completions")
    # Validate all phase 1 results
    for result in extract1_results:
        if not result:
            raise Exception("Phase 1 extraction failed")
    return {"phase": 2, "status": "started"}

# First fan-out group (all depend on start_pcd_extract_1)
@op
def status_tracker(context, extract1: dict) -> dict:
    """Extract status tracker data from PCD API"""
    return {"step": "status_tracker", "data": "tracked"}

@op
def financial_expense(context, extract1: dict) -> dict:
    """Extract financial expense data from PCD API"""
    return {"step": "financial_expense", "data": "expense"}

@op
def upcc_financial_reporting(context, extract1: dict) -> dict:
    """Extract UPCC financial reporting data from PCD API"""
    return {"step": "upcc_financial_reporting", "data": "upcc_fin"}

@op
def chc_financial_reporting(context, extract1: dict) -> dict:
    """Extract CHC financial reporting data from PCD API"""
    return {"step": "chc_financial_reporting", "data": "chc_fin"}

@op
def pcn_financial_reporting(context, extract1: dict) -> dict:
    """Extract PCN financial reporting data from PCD API"""
    return {"step": "pcn_financial_reporting", "data": "pcn_fin"}

@op
def nppcc_financial_reporting(context, extract1: dict) -> dict:
    """Extract NPPCC financial reporting data from PCD API"""
    return {"step": "nppcc_financial_reporting", "data": "nppcc_fin"}

@op
def fiscal_year_reporting_dates(context, extract1: dict) -> dict:
    """Extract fiscal year reporting dates from PCD API"""
    return {"step": "fiscal_year_reporting_dates", "data": "fiscal_dates"}

@op
def upcc_primary_care_patient_services(context, extract1: dict) -> dict:
    """Extract UPCC primary care patient services data from PCD API"""
    return {"step": "upcc_pcps", "data": "upcc_services"}

@op
def chc_primary_care_patient_services(context, extract1: dict) -> dict:
    """Extract CHC primary care patient services data from PCD API"""
    return {"step": "chc_pcps", "data": "chc_services"}

@op
def practitioner_role_mapping(context, extract1: dict) -> dict:
    """Extract practitioner role mapping data from PCD API"""
    return {"step": "practitioner_role_mapping", "data": "mapping"}

# Second fan-out group (all depend on start_pcd_extract_2)
@op
def provincial_risk_tracking(context, extract2: dict) -> dict:
    """Extract provincial risk tracking data from PCD API"""
    return {"step": "provincial_risk_tracking", "data": "risk"}

@op
def decision_log(context, extract2: dict) -> dict:
    """Extract decision log data from PCD API"""
    return {"step": "decision_log", "data": "decisions"}

@op
def ha_hierarchy(context, extract2: dict) -> dict:
    """Extract health authority hierarchy data from PCD API"""
    return {"step": "ha_hierarchy", "data": "hierarchy"}

@op
def hr_records(context, extract2: dict) -> dict:
    """Extract HR records data from PCD API"""
    return {"step": "hr_records", "data": "hr"}

@op
def uppc_budget(context, extract2: dict) -> dict:
    """Extract UPCC budget data from PCD API"""
    return {"step": "uppc_budget", "data": "upcc_budget"}

@op
def chc_budget(context, extract2: dict) -> dict:
    """Extract CHC budget data from PCD API"""
    return {"step": "chc_budget", "data": "chc_budget"}

@op
def pcn_budget(context, extract2: dict) -> dict:
    """Extract PCN budget data from PCD API"""
    return {"step": "pcn_budget", "data": "pcn_budget"}

@op
def nppcc_budget(context, extract2: dict) -> dict:
    """Extract NPPCC budget data from PCD API"""
    return {"step": "nppcc_budget", "data": "nppcc_budget"}

# Final upload step
@op(config_schema={"job_template_file": Field(String)})
def pcd_file_upload(context, *extract2_results: Any, job_template_file: str) -> dict:
    """Upload and process PCD files using Kubernetes job"""
    context.log.info(f"Starting PCD file upload with {len(extract2_results)} extract results")
    context.log.info(f"Using Kubernetes job template: {job_template_file}")
    
    # Validate all phase 2 results
    for result in extract2_results:
        if not result:
            raise Exception("Phase 2 extraction failed")
    
    # Submit Kubernetes job
    success = submit_k8s_job(job_template_file)
    if not success:
        raise Exception("PCD file upload Kubernetes job failed")
    
    return {"status": "uploaded", "files_processed": len(extract2_results)}

# Main job definition
@job
def pcd_etl_job():
    # Initial checks
    sftp_check = check_pcd_sftp_folder()
    shared_folder_check = check_pcd_shared_folder(sftp_check)
    
    # Phase 1 extraction start
    extract1 = start_pcd_extract_1(shared_folder_check)
    
    # First fan-out: all these depend on extract1
    status = status_tracker(extract1)
    expense = financial_expense(extract1)
    upcc_fin = upcc_financial_reporting(extract1)
    chc_fin = chc_financial_reporting(extract1)
    pcn_fin = pcn_financial_reporting(extract1)
    nppcc_fin = nppcc_financial_reporting(extract1)
    fiscal_dates = fiscal_year_reporting_dates(extract1)
    upcc_services = upcc_primary_care_patient_services(extract1)
    chc_services = chc_primary_care_patient_services(extract1)
    practitioner = practitioner_role_mapping(extract1)
    
    # Phase 2 extraction start (waits for all phase 1 results)
    extract2 = start_pcd_extract_2(
        status, expense, upcc_fin, chc_fin, pcn_fin, nppcc_fin,
        fiscal_dates, upcc_services, chc_services, practitioner
    )
    
    # Second fan-out: all these depend on extract2
    risk = provincial_risk_tracking(extract2)
    decisions = decision_log(extract2)
    hierarchy = ha_hierarchy(extract2)
    hr = hr_records(extract2)
    upcc_bud = uppc_budget(extract2)
    chc_bud = chc_budget(extract2)
    pcn_bud = pcn_budget(extract2)
    nppcc_bud = nppcc_budget(extract2)
    
    # Final upload (waits for all phase 2 results)
    upload = pcd_file_upload(
        risk, decisions, hierarchy, hr, upcc_bud, chc_bud, pcn_bud, nppcc_bud
    )
    
    # Notification would be added here in production
    # notification = send_notification(upload, success=True)

if __name__ == '__main__':
    # Example execution with minimal config
    from dagster import ModeDefinition, RunConfig
    
    # In production, would use proper config
    result = pcd_etl_job.execute_in_process(
        run_config=RunConfig(
            ops={
                "check_pcd_sftp_folder": {"job_template_file": "{{var.value.pcd_emtysftp_job}}"},
                "check_pcd_shared_folder": {"job_template_file": "{{var.value.pcd_emtydir_job}}"},
                "pcd_file_upload": {"job_template_file": "{{var.value.pcd_job}}"},
                "status_tracker": {"endpoint": "{{var.value.pcd_status_tracker_url}}"},
                "financial_expense": {"endpoint": "{{var.value.pcd_financial_expense_url}}"},
                "upcc_financial_reporting": {"endpoint": "{{var.value.pcd_upcc_financial_reporting_url}}"},
                "chc_financial_reporting": {"endpoint": "{{var.value.pcd_chc_financial_reporting_url}}"},
                "pcn_financial_reporting": {"endpoint": "{{var.value.pcd_pcn_financial_reporting_url}}"},
                "nppcc_financial_reporting": {"endpoint": "{{var.value.pcd_nppcc_financial_reporting_url}}"},
                "fiscal_year_reporting_dates": {"endpoint": "{{var.value.pcd_fiscal_year_reporting_dates_url}}"},
                "upcc_primary_care_patient_services": {"endpoint": "{{var.value.pcd_upcc_pcps_url}}"},
                "chc_primary_care_patient_services": {"endpoint": "{{var.value.pcd_chc_pcps_url}}"},
                "practitioner_role_mapping": {"endpoint": "{{var.value.pcd_practitioner_role_mapping_url}}"},
                "hr_records": {"endpoint": "{{var.value.pcd_hr_records_url}}"},
                "provincial_risk_tracking": {"endpoint": "{{var.value.pcd_provincial_risk_tracking_url}}"},
                "decision_log": {"endpoint": "{{var.value.pcd_decision_log_url}}"},
                "ha_hierarchy": {"endpoint": "{{var.value.pcd_ha_hierarchy_url}}"},
                "uppc_budget": {"endpoint": "{{var.value.pcd_upcc_budget_url}}"},
                "chc_budget": {"endpoint": "{{var.value.pcd_chc_budget_url}}"},
                "pcn_budget": {"endpoint": "{{var.value.pcd_pcn_budget_url}}"},
                "nppcc_budget": {"endpoint": "{{var.value.pcd_nppcc_budget_url}}"},
            }
        )
    )
    print(f"Job execution result: {result}")