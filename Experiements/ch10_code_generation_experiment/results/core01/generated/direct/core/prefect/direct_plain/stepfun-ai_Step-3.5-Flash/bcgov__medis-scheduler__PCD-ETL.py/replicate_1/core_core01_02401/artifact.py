from prefect import flow, task, variables
import subprocess
import time
import requests
import smtplib
from email.mime.text import MIMEText
from email.mime.multipart import MIMEMultipart


def run_kubernetes_job(variable_name):
    """Helper to run a Kubernetes job from a template file and wait for completion."""
    job_template_file = variables.get(variable_name)
    if not job_template_file:
        raise ValueError(f"Variable '{variable_name}' is not set.")
    
    # Create the job
    result = subprocess.run(
        ["kubectl", "apply", "-f", job_template_file],
        capture_output=True,
        text=True
    )
    if result.returncode != 0:
        raise Exception(f"Kubernetes job creation failed: {result.stderr}")
    
    # Extract job name from the template filename (safe default)
    job_name = job_template_file.split("/")[-1].replace(".yaml", "").replace(".yml", "")
    
    # Wait for job completion (polling)
    start_time = time.time()
    timeout = 600  # 10 minutes default timeout
    while time.time() - start_time < timeout:
        result = subprocess.run(
            ["kubectl", "get", "job", job_name, "-o", 
             "jsonpath='{.status.conditions[?(@.type==\"Complete\")].status}'"],
            capture_output=True,
            text=True
        )
        if result.returncode == 0 and result.stdout.strip().strip("'") == "True":
            return f"Job {job_name} completed."
        time.sleep(5)
    
    raise Exception(f"Job {job_name} did not complete within {timeout} seconds.")


def run_http_request(variable_name):
    """Helper to perform HTTP GET request to an endpoint stored in a variable."""
    endpoint = variables.get(variable_name)
    if not endpoint:
        raise ValueError(f"Variable '{variable_name}' is not set.")
    
    response = requests.get(endpoint, timeout=30)
    response.raise_for_status()
    try:
        return response.json()
    except:
        return response.text


@task
def check_pcd_sftp_folder():
    return run_kubernetes_job("pcd_emtysftp_job")


@task
def check_pcd_shared_folder():
    return run_kubernetes_job("pcd_emtydir_job")


@task
def start_pcd_extract_1():
    print("Starting PCD Extract Phase 1")
    return "phase1_started"


@task
def start_pcd_extract_2():
    print("Starting PCD Extract Phase 2")
    return "phase2_started"


@task
def financial_expense():
    return run_http_request("pcd_financial_expense_url")


@task
def upcc_financial_reportingr():
    return run_http_request("pcd_upcc_financial_reporting_url")


@task
def chc_financial_reporting():
    return run_http_request("pcd_chc_financial_reporting_url")


@task
def pcn_financial_reporting():
    return run_http_request("pcd_pcn_financial_reporting_url")


@task
def nppcc_financial_reporting():
    return run_http_request("pcd_nppcc_financial_reporting_url")


@task
def fiscal_year_reporting_dates():
    return run_http_request("pcd_fiscal_year_reporting_dates_url")


@task
def upcc_primary_care_patient_services():
    return run_http_request("pcd_upcc_pcps_url")


@task
def chc_primary_care_patient_services():
    return run_http_request("pcd_chc_pcps_url")


@task
def practitioner_role_mapping():
    return run_http_request("pcd_practitioner_role_mapping_url")


@task
def status_tracker():
    return run_http_request("pcd_status_tracker_url")


@task
def hr_records():
    return run_http_request("pcd_hr_records_url")


@task
def provincial_risk_tracking():
    return run_http_request("pcd_provincial_risk_tracking_url")


@task
def decision_log():
    return run_http_request("pcd_decision_log_url")


@task
def ha_hierarchy():
    return run_http_request("pcd_ha_hierarchy_url")


@task
def uppc_budget():
    return run_http_request("pcd_upcc_budget_url")


@task
def chc_budget():
    return run_http_request("pcd_chc_budget_url")


@task
def pcn_budget():
    return run_http_request("pcd_pcn_budget_url")


@task
def nppcc_budget():
    return run_http_request("pcd_nppcc_budget_url")


@task
def pcd_file_upload():
    return run_kubernetes_job("pcd_job")


@task
def etl_notification():
    """Send email notification about pipeline completion."""
    smtp_server = variables.get("smtp_server")
    smtp_port = int(variables.get("smtp_port", 25))
    sender = variables.get("email_sender")
    recipient = variables.get("email_recipient")
    
    if not all([smtp_server, sender, recipient]):
        raise ValueError("Email configuration variables (smtp_server, email_sender, email_recipient) are not set.")
    
    subject = "PCD ETL Pipeline Completed Successfully"
    body = "The PCD ETL pipeline has completed all phases successfully."
    
    msg = MIMEMultipart()
    msg['From'] = sender
    msg['To'] = recipient
    msg['Subject'] = subject
    msg.attach(MIMEText(body, 'plain'))
    
    try:
        with smtplib.SMTP(smtp_server, smtp_port) as server:
            server.send_message(msg)
    except Exception as e:
        raise Exception(f"Failed to send email notification: {e}")
    
    return "notification_sent"


@flow(name="pcd-etl")
def pcd_etl_flow():
    # Initial sequential checks
    check_sftp = check_pcd_sftp_folder.submit()
    check_shared = check_pcd_shared_folder.submit(wait_for=[check_sftp])
    start_extract1 = start_pcd_extract_1.submit(wait_for=[check_shared])
    
    # First fan-out: 10 parallel HTTP requests
    first_set_tasks = [
        financial_expense,
        upcc_financial_reportingr,
        chc_financial_reporting,
        pcn_financial_reporting,
        nppcc_financial_reporting,
        fiscal_year_reporting_dates,
        upcc_primary_care_patient_services,
        chc_primary_care_patient_services,
        practitioner_role_mapping,
        status_tracker
    ]
    first_set_futures = [task.submit(wait_for=[start_extract1]) for task in first_set_tasks]
    
    # Trigger second phase after all first-set tasks complete
    start_extract2 = start_pcd_extract_2.submit(wait_for=first_set_futures)
    
    # Second fan-out: 8 parallel HTTP requests
    second_set_tasks = [
        hr_records,
        provincial_risk_tracking,
        decision_log,
        ha_hierarchy,
        uppc_budget,
        chc_budget,
        pcn_budget,
        nppcc_budget
    ]
    second_set_futures = [task.submit(wait_for=[start_extract2]) for task in second_set_tasks]
    
    # File upload after all second-set tasks complete
    file_upload_future = pcd_file_upload.submit(wait_for=second_set_futures)
    
    # Final notification after file upload completes
    notification_future = etl_notification.submit(wait_for=[file_upload_future])
    
    # Wait for final notification to complete before flow exits
    return notification_future.result()


if __name__ == '__main__':
    pcd_etl_flow()