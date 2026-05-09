from prefect import flow, task
from prefect.tasks import task_input_hash
from typing import Any, List, Dict
import requests
import subprocess
import time
import smtplib
from email.mime.text import MIMEText
from email.mime.multipart import MIMEMultipart
import json
from datetime import datetime
from prefect.futures import PrefectFuture
from prefect import get_run_logger

# Configuration - these would typically come from Prefect blocks or environment variables
# Using minimal safe defaults
PCD_API_BASE_URL = "https://api.example.com/pcd"
KUBERNETES_NAMESPACE = "default"
EMAIL_SENDER = "etl-notifications@example.com"
EMAIL_RECIPIENTS = ["admin@example.com"]
SMTP_SERVER = "smtp.example.com"
SMTP_PORT = 587
SMTP_USERNAME = "user"
SMTP_PASSWORD = "password"

# Kubernetes job templates (simplified - would normally use k8s client)
JOB_TEMPLATES = {
    "pcd_emtysftp_job": "pcd-sftp-check-job.yaml",
    "pcd_emtydir_job": "pcd-dir-check-job.yaml",
    "pcd_job": "pcd-file-upload-job.yaml"
}

@task(retries=3, retry_delay_seconds=10, cache_key_fn=task_input_hash)
def check_pcd_sftp_folder(job_template_file: str) -> bool:
    """Check PCD SFTP folder for data availability using Kubernetes job."""
    logger = get_run_logger()
    logger.info(f"Running Kubernetes job with template: {job_template_file}")
    
    # Simplified Kubernetes job execution
    # In production, use kubernetes client or prefect-kubernetes
    try:
        # This would normally use kubectl apply or k8s client
        cmd = ["kubectl", "apply", "-f", job_template_file, "-n", KUBERNETES_NAMESPACE]
        result = subprocess.run(cmd, capture_output=True, text=True, check=True)
        logger.info(f"Kubernetes job started successfully: {result.stdout}")
        
        # Wait for job completion (simplified)
        time.sleep(5)
        return True
    except subprocess.CalledProcessError as e:
        logger.error(f"Failed to run Kubernetes job: {e.stderr}")
        raise
    except Exception as e:
        logger.error(f"Error checking SFTP folder: {e}")
        raise

@task(retries=3, retry_delay_seconds=10, cache_key_fn=task_input_hash)
def check_pcd_shared_folder(job_template_file: str) -> bool:
    """Check PCD shared folder for data availability using Kubernetes job."""
    logger = get_run_logger()
    logger.info(f"Running Kubernetes job with template: {job_template_file}")
    
    try:
        cmd = ["kubectl", "apply", "-f", job_template_file, "-n", KUBERNETES_NAMESPACE]
        result = subprocess.run(cmd, capture_output=True, text=True, check=True)
        logger.info(f"Kubernetes job started successfully: {result.stdout}")
        
        time.sleep(5)
        return True
    except subprocess.CalledProcessError as e:
        logger.error(f"Failed to run Kubernetes job: {e.stderr}")
        raise
    except Exception as e:
        logger.error(f"Error checking shared folder: {e}")
        raise

@task
def start_pcd_extract_1() -> Dict[str, Any]:
    """Start first phase of PCD data extraction."""
    logger = get_run_logger()
    logger.info("Starting first phase of PCD data extraction")
    
    # This step's mechanism is unknown, so we'll implement a placeholder
    # In production, this would contain the actual extraction logic
    return {"status": "started", "phase": 1, "timestamp": datetime.utcnow().isoformat()}

@task
def start_pcd_extract_2(upstream_results: List[Any]) -> Dict[str, Any]:
    """Start second phase of PCD data extraction."""
    logger = get_run_logger()
    logger.info("Starting second phase of PCD data extraction")
    logger.info(f"Received {len(upstream_results)} upstream results")
    
    # Process upstream results if needed
    return {"status": "started", "phase": 2, "timestamp": datetime.utcnow().isoformat()}

@task(retries=3, retry_delay_seconds=5)
def make_http_request(endpoint: str) -> Dict[str, Any]:
    """Make HTTP request to PCD API endpoint."""
    logger = get_run_logger()
    logger.info(f"Making HTTP request to: {endpoint}")
    
    try:
        # Construct full URL if endpoint is relative
        if endpoint.startswith("/"):
            url = f"{PCD_API_BASE_URL}{endpoint}"
        elif endpoint.startswith("http"):
            url = endpoint
        else:
            url = f"{PCD_API_BASE_URL}/{endpoint}"
        
        response = requests.get(url, timeout=30)
        response.raise_for_status()
        
        data = response.json()
        logger.info(f"Successfully retrieved data from {endpoint}")
        
        return {
            "endpoint": endpoint,
            "status_code": response.status_code,
            "data": data,
            "timestamp": datetime.utcnow().isoformat()
        }
    except requests.exceptions.RequestException as e:
        logger.error(f"HTTP request failed for {endpoint}: {e}")
        raise
    except Exception as e:
        logger.error(f"Error processing response from {endpoint}: {e}")
        raise

@task(retries=3, retry_delay_seconds=10)
def pcd_file_upload(job_template_file: str, upstream_results: List[Any]) -> Dict[str, Any]:
    """Upload and process PCD files using Kubernetes job."""
    logger = get_run_logger()
    logger.info(f"Running PCD file upload job with template: {job_template_file}")
    logger.info(f"Processing {len(upstream_results)} upstream results")
    
    try:
        cmd = ["kubectl", "apply", "-f", job_template_file, "-n", KUBERNETES_NAMESPACE]
        result = subprocess.run(cmd, capture_output=True, text=True, check=True)
        logger.info(f"PCD file upload job started successfully: {result.stdout}")
        
        # Simulate processing time
        time.sleep(10)
        
        return {
            "job": job_template_file,
            "status": "completed",
            "output": result.stdout,
            "timestamp": datetime.utcnow().isoformat()
        }
    except subprocess.CalledProcessError as e:
        logger.error(f"Failed to run PCD file upload job: {e.stderr}")
        raise
    except Exception as e:
        logger.error(f"Error in PCD file upload: {e}")
        raise

@task
def send_etl_notification(pipeline_result: Dict[str, Any], success: bool) -> bool:
    """Send email notification based on pipeline execution results."""
    logger = get_run_logger()
    
    if success:
        subject = "PCD ETL Pipeline Completed Successfully"
        body = f"""
        The PCD ETL pipeline has completed successfully.
        
        Completion Time: {datetime.utcnow().isoformat()}
        Pipeline Result: {json.dumps(pipeline_result, indent=2)}
        
        All extraction and processing steps completed without errors.
        """
    else:
        subject = "PCD ETL Pipeline Failed"
        body = f"""
        The PCD ETL pipeline has failed.
        
        Failure Time: {datetime.utcnow().isoformat()}
        Pipeline Result: {json.dumps(pipeline_result, indent=2)}
        
        Please check the logs for details.
        """
    
    try:
        msg = MIMEMultipart()
        msg["From"] = EMAIL_SENDER
        msg["To"] = ", ".join(EMAIL_RECIPIENTS)
        msg["Subject"] = subject
        
        msg.attach(MIMEText(body, "plain"))
        
        with smtplib.SMTP(SMTP_SERVER, SMTP_PORT) as server:
            server.starttls()
            server.login(SMTP_USERNAME, SMTP_PASSWORD)
            server.send_message(msg)
        
        logger.info(f"Notification email sent successfully to {EMAIL_RECIPIENTS}")
        return True
    except Exception as e:
        logger.error(f"Failed to send notification email: {e}")
        # Don't raise - notification failure shouldn't fail the whole pipeline
        return False

@flow(name="pcd-etl", description="ETL pipeline for PCD data with multiple HTTP API calls and Kubernetes job")
def pcd_etl_flow():
    """Main PCD ETL pipeline flow."""
    logger = get_run_logger()
    logger.info("Starting PCD ETL pipeline")
    
    # Step 1: Check PCD SFTP Folder
    sftp_check = check_pcd_sftp_folder.submit(JOB_TEMPLATES["pcd_emtysftp_job"])
    
    # Step 2: Check PCD Shared Folder (depends on Step 1)
    shared_folder_check = check_pcd_shared_folder.submit(
        JOB_TEMPLATES["pcd_emtydir_job"],
        wait_for=[sftp_check]
    )
    
    # Step 3: Start PCD Extract 1 (depends on Step 2)
    extract_1 = start_pcd_extract_1.submit(wait_for=[shared_folder_check])
    
    # Step 4: Parallel HTTP API calls (all depend on Step 3)
    financial_expense = make_http_request.submit(
        "{{var.value.pcd_financial_expense_url}}",
        wait_for=[extract_1]
    )
    
    upcc_financial_reporting = make_http_request.submit(
        "{{var.value.pcd_upcc_financial_reporting_url}}",
        wait_for=[extract_1]
    )
    
    chc_financial_reporting = make_http_request.submit(
        "{{var.value.pcd_chc_financial_reporting_url}}",
        wait_for=[extract_1]
    )
    
    pcn_financial_reporting = make_http_request.submit(
        "{{var.value.pcd_pcn_financial_reporting_url}}",
        wait_for=[extract_1]
    )
    
    nppcc_financial_reporting = make_http_request.submit(
        "{{var.value.pcd_nppcc_financial_reporting_url}}",
        wait_for=[extract_1]
    )
    
    fiscal_year_dates = make_http_request.submit(
        "{{var.value.pcd_fiscal_year_reporting_dates_url}}",
        wait_for=[extract_1]
    )
    
    upcc_pcps = make_http_request.submit(
        "{{var.value.pcd_upcc_pcps_url}}",
        wait_for=[extract_1]
    )
    
    chc_pcps = make_http_request.submit(
        "{{var.value.pcd_chc_pcps_url}}",
        wait_for=[extract_1]
    )
    
    practitioner_role_mapping = make_http_request.submit(
        "{{var.value.pcd_practitioner_role_mapping_url}}",
        wait_for=[extract_1]
    )
    
    status_tracker = make_http_request.submit(
        "{{var.value.pcd_status_tracker_url}}",
        wait_for=[extract_1]
    )
    
    # Gather all results from first phase
    phase1_results = [
        financial_expense,
        upcc_financial_reporting,
        chc_financial_reporting,
        pcn_financial_reporting,
        nppcc_financial_reporting,
        fiscal_year_dates,
        upcc_pcps,
        chc_pcps,
        practitioner_role_mapping,
        status_tracker
    ]
    
    # Step 5: Start PCD Extract 2 (depends on all phase 1 tasks)
    extract_2 = start_pcd_extract_2.submit(
        phase1_results,
        wait_for=phase1_results
    )
    
    # Step 6: Second phase HTTP API calls (all depend on Step 5)
    provincial_risk_tracking = make_http_request.submit(
        "{{var.value.pcd_provincial_risk_tracking_url}}",
        wait_for=[extract_2]
    )
    
    decision_log = make_http_request.submit(
        "{{var.value.pcd_decision_log_url}}",
        wait_for=[extract_2]
    )
    
    ha_hierarchy = make_http_request.submit(
        "{{var.value.pcd_ha_hierarchy_url}}",
        wait_for=[extract_2]
    )
    
    hr_records = make_http_request.submit(
        "{{var.value.pcd_hr_records_url}}",
        wait_for=[extract_2]
    )
    
    upcc_budget = make_http_request.submit(
        "{{var.value.pcd_upcc_budget_url}}",
        wait_for=[extract_2]
    )
    
    chc_budget = make_http_request.submit(
        "{{var.value.pcd_chc_budget_url}}",
        wait_for=[extract_2]
    )
    
    pcn_budget = make_http_request.submit(
        "{{var.value.pcd_pcn_budget_url}}",
        wait_for=[extract_2]
    )
    
    nppcc_budget = make_http_request.submit(
        "{{var.value.pcd_nppcc_budget_url}}",
        wait_for=[extract_2]
    )
    
    # Gather all results from second phase
    phase2_results = [
        provincial_risk_tracking,
        decision_log,
        ha_hierarchy,
        hr_records,
        upcc_budget,
        chc_budget,
        pcn_budget,
        nppcc_budget
    ]
    
    # Step 7: PCD File Upload (depends on all phase 2 tasks)
    file_upload = pcd_file_upload.submit(
        JOB_TEMPLATES["pcd_job"],
        phase2_results,
        wait_for=phase2_results
    )
    
    # Step 8: Send notification (depends on file upload)
    # Collect pipeline results for notification
    pipeline_result = {
        "sftp_check": sftp_check.result(),
        "shared_folder_check": shared_folder_check.result(),
        "extract_1": extract_1.result(),
        "extract_2": extract_2.result(),
        "file_upload": file_upload.result(),
        "completion_time": datetime.utcnow().isoformat()
    }
    
    notification_sent = send_etl_notification.submit(
        pipeline_result,
        True,  # Assuming success for this example
        wait_for=[file_upload]
    )
    
    # Wait for all tasks to complete
    notification_sent.result()
    
    logger.info("PCD ETL pipeline completed successfully")
    return pipeline_result

if __name__ == "__main__":
    # Schedule configuration would be added here for deployment
    # Example: schedule=CronSchedule(cron="0 0 * * *")
    # Since schedule type is unknown, we'll run it once
    pcd_etl_flow()