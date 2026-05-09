from prefect import flow, task
import requests
import subprocess
import os
import smtplib
from email.mime.text import MIMEText
from typing import List

# Helper function to get Prefect variables with safe defaults
def get_var(name: str, default: str = "") -> str:
    """Get Prefect variable value or return default."""
    try:
        from prefect.variables import get
        return get(name) or default
    except Exception:
        return default

# Kubernetes job runner using shell_command mechanism
@task
def run_kubernetes_job(job_template_file: str) -> str:
    """Run a Kubernetes job using kubectl apply (shell_command mechanism)."""
    if not job_template_file:
        raise ValueError("job_template_file is required")
    
    # Check if kubectl is available
    try:
        subprocess.run(["kubectl", "version", "--client"], capture_output=True, check=True)
    except (subprocess.CalledProcessError, FileNotFoundError):
        raise RuntimeError("kubectl is not available or not configured")
    
    # Apply the job template
    try:
        result = subprocess.run(
            ["kubectl", "apply", "-f", job_template_file],
            capture_output=True,
            text=True,
            check=True
        )
        return f"Kubernetes job applied: {result.stdout.strip()}"
    except subprocess.CalledProcessError as e:
        raise RuntimeError(f"Failed to apply Kubernetes job: {e.stderr}")

# HTTP request task
@task
def make_http_request(endpoint: str, task_name: str = "") -> dict:
    """Make HTTP GET request (http_request mechanism)."""
    if not endpoint:
        raise ValueError(f"endpoint is required for {task_name}")
    
    try:
        response = requests.get(endpoint, timeout=30)
        response.raise_for_status()
        return response.json()
    except requests.RequestException as e:
        raise RuntimeError(f"HTTP request failed for {task_name}: {e}")

# Unknown mechanism tasks - using shell_command as safe default
@task
def run_shell_command(command: str = "", task_name: str = "") -> str:
    """Run a shell command (shell_command mechanism)."""
    if not command:
        # Safe default: no-op for unknown steps
        return f"{task_name} completed (no-op)"
    
    try:
        result = subprocess.run(
            command,
            shell=True,
            capture_output=True,
            text=True,
            check=True
        )
        return result.stdout.strip()
    except subprocess.CalledProcessError as e:
        raise RuntimeError(f"Shell command failed for {task_name}: {e.stderr}")

# Notification task
@task
def send_email_notification(success: bool, pipeline_name: str = "pcd-etl") -> str:
    """Send email notification (notification mechanism)."""
    # Get email configuration from environment variables
    smtp_server = os.getenv("SMTP_SERVER", "smtp.example.com")
    smtp_port = int(os.getenv("SMTP_PORT", 587))
    sender = os.getenv("EMAIL_SENDER", "pipeline@example.com")
    receiver = os.getenv("EMAIL_RECEIVER", "admin@example.com")
    password = os.getenv("EMAIL_PASSWORD", "")
    
    subject = f"Pipeline {pipeline_name} - {'SUCCESS' if success else 'FAILED'}"
    body = f"Pipeline {pipeline_name} execution {'completed successfully' if success else 'failed'}."
    
    msg = MIMEText(body)
    msg['Subject'] = subject
    msg['From'] = sender
    msg['To'] = receiver
    
    try:
        with smtplib.SMTP(smtp_server, smtp_port) as server:
            server.starttls()
            if password:
                server.login(sender, password)
            server.send_message(msg)
        return f"Email notification sent to {receiver}"
    except Exception as e:
        # Log but don't fail the pipeline for notification issues
        return f"Failed to send email notification: {e}"

# Pipeline tasks
@task
def check_pcd_sftp_folder() -> str:
    """Check PCD SFTP folder for data availability."""
    job_template = get_var("pcd_emtysftp_job", "")
    return run_kubernetes_job(job_template)

@task
def check_pcd_shared_folder() -> str:
    """Check PCD shared folder for data availability."""
    job_template = get_var("pcd_emtydir_job", "")
    return run_kubernetes_job(job_template)

@task
def start_pcd_extract_1() -> str:
    """Start first phase of PCD data extraction (unknown mechanism)."""
    # Safe default: no-op for unknown mechanism
    return run_shell_command("", "Start_PCD_Extract_1")

@task
def start_pcd_extract_2() -> str:
    """Start second phase of PCD data extraction (unknown mechanism)."""
    # Safe default: no-op for unknown mechanism
    return run_shell_command("", "Start_PCD_Extract_2")

# First phase HTTP tasks (fan-out from Start_PCD_Extract_1)
@task
def status_tracker() -> dict:
    endpoint = get_var("pcd_status_tracker_url", "")
    return make_http_request(endpoint, "Status_Tracker")

@task
def financial_expense() -> dict:
    endpoint = get_var("pcd_financial_expense_url", "")
    return make_http_request(endpoint, "Financial_Expense")

@task
def upcc_financial_reportingr() -> dict:
    endpoint = get_var("pcd_upcc_financial_reporting_url", "")
    return make_http_request(endpoint, "UPCC_Financial_Reportingr")

@task
def chc_financial_reporting() -> dict:
    endpoint = get_var("pcd_chc_financial_reporting_url", "")
    return make_http_request(endpoint, "CHC_Financial_reporting")

@task
def pcn_financial_reporting() -> dict:
    endpoint = get_var("pcd_pcn_financial_reporting_url", "")
    return make_http_request(endpoint, "PCN_Financial_Reporting")

@task
def nppcc_financial_reporting() -> dict:
    endpoint = get_var("pcd_nppcc_financial_reporting_url", "")
    return make_http_request(endpoint, "NPPCC_Financial_Reporting")

@task
def fiscal_year_reporting_dates() -> dict:
    endpoint = get_var("pcd_fiscal_year_reporting_dates_url", "")
    return make_http_request(endpoint, "Fiscal_Year_Reporting_Dates")

@task
def upcc_primary_care_patient_services() -> dict:
    endpoint = get_var("pcd_upcc_pcps_url", "")
    return make_http_request(endpoint, "UPCC_Primary_Care_Patient_Services")

@task
def chc_primary_care_patient_services() -> dict:
    endpoint = get_var("pcd_chc_pcps_url", "")
    return make_http_request(endpoint, "CHC_Primary_Care_Patient_Services")

@task
def practitioner_role_mapping() -> dict:
    endpoint = get_var("pcd_practitioner_role_mapping_url", "")
    return make_http_request(endpoint, "Practitioner_Role_Mapping")

# Second phase HTTP tasks (fan-out from Start_PCD_Extract_2)
@task
def provincial_risk_tracking() -> dict:
    endpoint = get_var("pcd_provincial_risk_tracking_url", "")
    return make_http_request(endpoint, "Provincial_Risk_Tracking")

@task
def decision_log() -> dict:
    endpoint = get_var("pcd_decision_log_url", "")
    return make_http_request(endpoint, "Decision_Log")

@task
def ha_hierarchy() -> dict:
    endpoint = get_var("pcd_ha_hierarchy_url", "")
    return make_http_request(endpoint, "HA_Hierarchy")

@task
def hr_records() -> dict:
    endpoint = get_var("pcd_hr_records_url", "")
    return make_http_request(endpoint, "HR_Records")

@task
def uppc_budget() -> dict:
    endpoint = get_var("pcd_upcc_budget_url", "")
    return make_http_request(endpoint, "UPPC_Budget")

@task
def chc_budget() -> dict:
    endpoint = get_var("pcd_chc_budget_url", "")
    return make_http_request(endpoint, "CHC_Budget")

@task
def pcn_budget() -> dict:
    endpoint = get_var("pcd_pcn_budget_url", "")
    return make_http_request(endpoint, "PCN_Budget")

@task
def nppcc_budget() -> dict:
    endpoint = get_var("pcd_nppcc_budget_url", "")
    return make_http_request(endpoint, "NPPCC_Budget")

@task
def pcd_file_upload() -> str:
    """Upload and process PCD files using Kubernetes job."""
    job_template = get_var("pcd_job", "")
    return run_kubernetes_job(job_template)

@task
def etl_notification(success: bool) -> str:
    """Send email notification based on pipeline execution results."""
    return send_email_notification(success)

# Main flow
@flow(name="pcd-etl")
def pcd_etl_flow() -> None:
    """PCD ETL pipeline with fan-out/fan-in pattern."""
    # Sequential initial checks
    sftp_check = check_pcd_sftp_folder()
    shared_check = check_pcd_shared_folder(upstream_tasks=[sftp_check])
    extract1 = start_pcd_extract_1(upstream_tasks=[shared_check])
    
    # First fan-out: 10 parallel HTTP requests
    first_phase_futures: List = [
        status_tracker.submit(extract1),
        financial_expense.submit(extract1),
        upcc_financial_reportingr.submit(extract1),
        chc_financial_reporting.submit(extract1),
        pcn_financial_reporting.submit(extract1),
        nppcc_financial_reporting.submit(extract1),
        fiscal_year_reporting_dates.submit(extract1),
        upcc_primary_care_patient_services.submit(extract1),
        chc_primary_care_patient_services.submit(extract1),
        practitioner_role_mapping.submit(extract1)
    ]
    
    # Wait for all first phase tasks (fan-in)
    # We don't need results, just dependency synchronization
    for future in first_phase_futures:
        future.result()
    
    # Start second phase after all first phase tasks complete
    extract2 = start_pcd_extract_2(upstream_tasks=first_phase_futures)
    
    # Second fan-out: 8 parallel HTTP requests
    second_phase_futures: List = [
        provincial_risk_tracking.submit(extract2),
        decision_log.submit(extract2),
        ha_hierarchy.submit(extract2),
        hr_records.submit(extract2),
        uppc_budget.submit(extract2),
        chc_budget.submit(extract2),
        pcn_budget.submit(extract2),
        nppcc_budget.submit(extract2)
    ]
    
    # Wait for all second phase tasks (fan-in)
    for future in second_phase_futures:
        future.result()
    
    # File upload after all second phase tasks complete
    file_upload = pcd_file_upload(upstream_tasks=second_phase_futures)
    
    # Send notification (success only - for failure notification, 
    # we would need to adjust flow to run on failure as well)
    etl_notification(True, upstream_tasks=[file_upload])

# Deployment note: For scheduling, create a Prefect deployment with:
# - Schedule: unknown (adjust as needed)
# - Timezone: UTC
# - Catchup: False

if __name__ == "__main__":
    pcd_etl_flow()