import asyncio
from typing import List, Dict, Any
from prefect import flow, task
from prefect.tasks import task_input_hash
import requests
import subprocess
import time
import smtplib
from email.mime.text import MIMEText
from email.mime.multipart import MIMEMultipart
import logging

# Configure logging
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

# Configuration - these would typically come from Prefect blocks or environment variables
# Using safe defaults for demonstration
PCD_API_BASE_URL = "https://api.example.com/pcd"
EMAIL_CONFIG = {
    "smtp_server": "smtp.example.com",
    "smtp_port": 587,
    "sender_email": "etl-notifications@example.com",
    "receiver_email": "admin@example.com",
    "username": "user",
    "password": "password"
}

@task(retries=3, retry_delay_seconds=10)
def check_pcd_sftp_folder(job_template_file: str = "pcd_emtysftp_job.yaml") -> bool:
    """
    Check PCD SFTP folder for data availability using Kubernetes job.
    """
    logger.info(f"Checking PCD SFTP folder using job template: {job_template_file}")
    try:
        # In a real implementation, this would use Kubernetes Python client
        # For demonstration, we'll simulate with a shell command
        result = subprocess.run(
            ["kubectl", "apply", "-f", job_template_file],
            capture_output=True,
            text=True,
            check=True
        )
        logger.info(f"Kubernetes job created: {result.stdout}")
        
        # Simulate waiting for job completion
        time.sleep(2)
        
        # Check job status (simplified)
        status_result = subprocess.run(
            ["kubectl", "get", "jobs", "-o", "jsonpath={.items[0].status.succeeded}"],
            capture_output=True,
            text=True
        )
        
        if status_result.returncode == 0 and status_result.stdout.strip() == "1":
            logger.info("SFTP folder check completed successfully")
            return True
        else:
            logger.error("SFTP folder check failed")
            return False
            
    except subprocess.CalledProcessError as e:
        logger.error(f"Failed to run Kubernetes job: {e}")
        raise
    except Exception as e:
        logger.error(f"Error checking SFTP folder: {e}")
        raise

@task(retries=3, retry_delay_seconds=10)
def check_pcd_shared_folder(job_template_file: str = "pcd_emtydir_job.yaml") -> bool:
    """
    Check PCD shared folder for data availability using Kubernetes job.
    """
    logger.info(f"Checking PCD shared folder using job template: {job_template_file}")
    try:
        # In a real implementation, this would use Kubernetes Python client
        # For demonstration, we'll simulate with a shell command
        result = subprocess.run(
            ["kubectl", "apply", "-f", job_template_file],
            capture_output=True,
            text=True,
            check=True
        )
        logger.info(f"Kubernetes job created: {result.stdout}")
        
        # Simulate waiting for job completion
        time.sleep(2)
        
        # Check job status (simplified)
        status_result = subprocess.run(
            ["kubectl", "get", "jobs", "-o", "jsonpath={.items[0].status.succeeded}"],
            capture_output=True,
            text=True
        )
        
        if status_result.returncode == 0 and status_result.stdout.strip() == "1":
            logger.info("Shared folder check completed successfully")
            return True
        else:
            logger.error("Shared folder check failed")
            return False
            
    except subprocess.CalledProcessError as e:
        logger.error(f"Failed to run Kubernetes job: {e}")
        raise
    except Exception as e:
        logger.error(f"Error checking shared folder: {e}")
        raise

@task
def start_pcd_extract_1() -> Dict[str, Any]:
    """
    Start first phase of PCD data extraction.
    """
    logger.info("Starting first phase of PCD data extraction")
    # This step likely coordinates the start of extraction process
    # Return metadata or status for downstream tasks
    return {"phase": 1, "status": "started", "timestamp": time.time()}

@task
def start_pcd_extract_2(extract_results: List[Dict[str, Any]]) -> Dict[str, Any]:
    """
    Start second phase of PCD data extraction after all phase 1 tasks complete.
    """
    logger.info("Starting second phase of PCD data extraction")
    # Log completion of all phase 1 tasks
    for result in extract_results:
        logger.info(f"Phase 1 task completed: {result.get('task_name', 'unknown')}")
    
    return {"phase": 2, "status": "started", "timestamp": time.time()}

@task(retries=3, retry_delay_seconds=5)
def financial_expense(endpoint: str = None) -> Dict[str, Any]:
    """
    Extract financial expense data from PCD API.
    """
    url = endpoint or f"{PCD_API_BASE_URL}/financial-expense"
    logger.info(f"Extracting financial expense data from: {url}")
    
    try:
        response = requests.get(url, timeout=30)
        response.raise_for_status()
        data = response.json()
        logger.info(f"Successfully extracted financial expense data: {len(data)} records")
        return {"task_name": "financial_expense", "status": "success", "data_count": len(data)}
    except requests.exceptions.RequestException as e:
        logger.error(f"Failed to extract financial expense data: {e}")
        raise

@task(retries=3, retry_delay_seconds=5)
def upcc_financial_reporting(endpoint: str = None) -> Dict[str, Any]:
    """
    Extract UPCC financial reporting data from PCD API.
    """
    url = endpoint or f"{PCD_API_BASE_URL}/upcc-financial-reporting"
    logger.info(f"Extracting UPCC financial reporting data from: {url}")
    
    try:
        response = requests.get(url, timeout=30)
        response.raise_for_status()
        data = response.json()
        logger.info(f"Successfully extracted UPCC financial reporting data: {len(data)} records")
        return {"task_name": "upcc_financial_reporting", "status": "success", "data_count": len(data)}
    except requests.exceptions.RequestException as e:
        logger.error(f"Failed to extract UPCC financial reporting data: {e}")
        raise

@task(retries=3, retry_delay_seconds=5)
def chc_financial_reporting(endpoint: str = None) -> Dict[str, Any]:
    """
    Extract CHC financial reporting data from PCD API.
    """
    url = endpoint or f"{PCD_API_BASE_URL}/chc-financial-reporting"
    logger.info(f"Extracting CHC financial reporting data from: {url}")
    
    try:
        response = requests.get(url, timeout=30)
        response.raise_for_status()
        data = response.json()
        logger.info(f"Successfully extracted CHC financial reporting data: {len(data)} records")
        return {"task_name": "chc_financial_reporting", "status": "success", "data_count": len(data)}
    except requests.exceptions.RequestException as e:
        logger.error(f"Failed to extract CHC financial reporting data: {e}")
        raise

@task(retries=3, retry_delay_seconds=5)
def pcn_financial_reporting(endpoint: str = None) -> Dict[str, Any]:
    """
    Extract PCN financial reporting data from PCD API.
    """
    url = endpoint or f"{PCD_API_BASE_URL}/pcn-financial-reporting"
    logger.info(f"Extracting PCN financial reporting data from: {url}")
    
    try:
        response = requests.get(url, timeout=30)
        response.raise_for_status()
        data = response.json()
        logger.info(f"Successfully extracted PCN financial reporting data: {len(data)} records")
        return {"task_name": "pcn_financial_reporting", "status": "success", "data_count": len(data)}
    except requests.exceptions.RequestException as e:
        logger.error(f"Failed to extract PCN financial reporting data: {e}")
        raise

@task(retries=3, retry_delay_seconds=5)
def nppcc_financial_reporting(endpoint: str = None) -> Dict[str, Any]:
    """
    Extract NPPCC financial reporting data from PCD API.
    """
    url = endpoint or f"{PCD_API_BASE_URL}/nppcc-financial-reporting"
    logger.info(f"Extracting NPPCC financial reporting data from: {url}")
    
    try:
        response = requests.get(url, timeout=30)
        response.raise_for_status()
        data = response.json()
        logger.info(f"Successfully extracted NPPCC financial reporting data: {len(data)} records")
        return {"task_name": "nppcc_financial_reporting", "status": "success", "data_count": len(data)}
    except requests.exceptions.RequestException as e:
        logger.error(f"Failed to extract NPPCC financial reporting data: {e}")
        raise

@task(retries=3, retry_delay_seconds=5)
def fiscal_year_reporting_dates(endpoint: str = None) -> Dict[str, Any]:
    """
    Extract fiscal year reporting dates from PCD API.
    """
    url = endpoint or f"{PCD_API_BASE_URL}/fiscal-year-reporting-dates"
    logger.info(f"Extracting fiscal year reporting dates from: {url}")
    
    try:
        response = requests.get(url, timeout=30)
        response.raise_for_status()
        data = response.json()
        logger.info(f"Successfully extracted fiscal year reporting dates: {len(data)} records")
        return {"task_name": "fiscal_year_reporting_dates", "status": "success", "data_count": len(data)}
    except requests.exceptions.RequestException as e:
        logger.error(f"Failed to extract fiscal year reporting dates: {e}")
        raise

@task(retries=3, retry_delay_seconds=5)
def upcc_primary_care_patient_services(endpoint: str = None) -> Dict[str, Any]:
    """
    Extract UPCC primary care patient services data from PCD API.
    """
    url = endpoint or f"{PCD_API_BASE_URL}/upcc-primary-care-patient-services"
    logger.info(f"Extracting UPCC primary care patient services data from: {url}")
    
    try:
        response = requests.get(url, timeout=30)
        response.raise_for_status()
        data = response.json()
        logger.info(f"Successfully extracted UPCC primary care patient services data: {len(data)} records")
        return {"task_name": "upcc_primary_care_patient_services", "status": "success", "data_count": len(data)}
    except requests.exceptions.RequestException as e:
        logger.error(f"Failed to extract UPCC primary care patient services data: {e}")
        raise

@task(retries=3, retry_delay_seconds=5)
def chc_primary_care_patient_services(endpoint: str = None) -> Dict[str, Any]:
    """
    Extract CHC primary care patient services data from PCD API.
    """
    url = endpoint or f"{PCD_API_BASE_URL}/chc-primary-care-patient-services"
    logger.info(f"Extracting CHC primary care patient services data from: {url}")
    
    try:
        response = requests.get(url, timeout=30)
        response.raise_for_status()
        data = response.json()
        logger.info(f"Successfully extracted CHC primary care patient services data: {len(data)} records")
        return {"task_name": "chc_primary_care_patient_services", "status": "success", "data_count": len(data)}
    except requests.exceptions.RequestException as e:
        logger.error(f"Failed to extract CHC primary care patient services data: {e}")
        raise

@task(retries=3, retry_delay_seconds=5)
def practitioner_role_mapping(endpoint: str = None) -> Dict[str, Any]:
    """
    Extract practitioner role mapping data from PCD API.
    """
    url = endpoint or f"{PCD_API_BASE_URL}/practitioner-role-mapping"
    logger.info(f"Extracting practitioner role mapping data from: {url}")
    
    try:
        response = requests.get(url, timeout=30)
        response.raise_for_status()
        data = response.json()
        logger.info(f"Successfully extracted practitioner role mapping data: {len(data)} records")
        return {"task_name": "practitioner_role_mapping", "status": "success", "data_count": len(data)}
    except requests.exceptions.RequestException as e:
        logger.error(f"Failed to extract practitioner role mapping data: {e}")
        raise

@task(retries=3, retry_delay_seconds=5)
def status_tracker(endpoint: str = None) -> Dict[str, Any]:
    """
    Extract status tracker data from PCD API.
    """
    url = endpoint or f"{PCD_API_BASE_URL}/status-tracker"
    logger.info(f"Extracting status tracker data from: {url}")
    
    try:
        response = requests.get(url, timeout=30)
        response.raise_for_status()
        data = response.json()
        logger.info(f"Successfully extracted status tracker data: {len(data)} records")
        return {"task_name": "status_tracker", "status": "success", "data_count": len(data)}
    except requests.exceptions.RequestException as e:
        logger.error(f"Failed to extract status tracker data: {e}")
        raise

@task(retries=3, retry_delay_seconds=5)
def hr_records(endpoint: str = None) -> Dict[str, Any]:
    """
    Extract HR records data from PCD API.
    """
    url = endpoint or f"{PCD_API_BASE_URL}/hr-records"
    logger.info(f"Extracting HR records data from: {url}")
    
    try:
        response = requests.get(url, timeout=30)
        response.raise_for_status()
        data = response.json()
        logger.info(f"Successfully extracted HR records data: {len(data)} records")
        return {"task_name": "hr_records", "status": "success", "data_count": len(data)}
    except requests.exceptions.RequestException as e:
        logger.error(f"Failed to extract HR records data: {e}")
        raise

@task(retries=3, retry_delay_seconds=5)
def provincial_risk_tracking(endpoint: str = None) -> Dict[str, Any]:
    """
    Extract provincial risk tracking data from PCD API.
    """
    url = endpoint or f"{PCD_API_BASE_URL}/provincial-risk-tracking"
    logger.info(f"Extracting provincial risk tracking data from: {url}")
    
    try:
        response = requests.get(url, timeout=30)
        response.raise_for_status()
        data = response.json()
        logger.info(f"Successfully extracted provincial risk tracking data: {len(data)} records")
        return {"task_name": "provincial_risk_tracking", "status": "success", "data_count": len(data)}
    except requests.exceptions.RequestException as e:
        logger.error(f"Failed to extract provincial risk tracking data: {e}")
        raise

@task(retries=3, retry_delay_seconds=5)
def decision_log(endpoint: str = None) -> Dict[str, Any]:
    """
    Extract decision log data from PCD API.
    """
    url = endpoint or f"{PCD_API_BASE_URL}/decision-log"
    logger.info(f"Extracting decision log data from: {url}")
    
    try:
        response = requests.get(url, timeout=30)
        response.raise_for_status()
        data = response.json()
        logger.info(f"Successfully extracted decision log data: {len(data)} records")
        return {"task_name": "decision_log", "status": "success", "data_count": len(data)}
    except requests.exceptions.RequestException as e:
        logger.error(f"Failed to extract decision log data: {e}")
        raise

@task(retries=3, retry_delay_seconds=5)
def ha_hierarchy(endpoint: str = None) -> Dict[str, Any]:
    """
    Extract health authority hierarchy data from PCD API.
    """
    url = endpoint or f"{PCD_API_BASE_URL}/ha-hierarchy"
    logger.info(f"Extracting health authority hierarchy data from: {url}")
    
    try:
        response = requests.get(url, timeout=30)
        response.raise_for_status()
        data = response.json()
        logger.info(f"Successfully extracted health authority hierarchy data: {len(data)} records")
        return {"task_name": "ha_hierarchy", "status": "success", "data_count": len(data)}
    except requests.exceptions.RequestException as e:
        logger.error(f"Failed to extract health authority hierarchy data: {e}")
        raise

@task(retries=3, retry_delay_seconds=5)
def upcc_budget(endpoint: str = None) -> Dict[str, Any]:
    """
    Extract UPCC budget data from PCD API.
    """
    url = endpoint or f"{PCD_API_BASE_URL}/upcc-budget"
    logger.info(f"Extracting UPCC budget data from: {url}")
    
    try:
        response = requests.get(url, timeout=30)
        response.raise_for_status()
        data = response.json()
        logger.info(f"Successfully extracted UPCC budget data: {len(data)} records")
        return {"task_name": "upcc_budget", "status": "success", "data_count": len(data)}
    except requests.exceptions.RequestException as e:
        logger.error(f"Failed to extract UPCC budget data: {e}")
        raise

@task(retries=3, retry_delay_seconds=5)
def chc_budget(endpoint: str = None) -> Dict[str, Any]:
    """
    Extract CHC budget data from PCD API.
    """
    url = endpoint or f"{PCD_API_BASE_URL}/chc-budget"
    logger.info(f"Extracting CHC budget data from: {url}")
    
    try:
        response = requests.get(url, timeout=30)
        response.raise_for_status()
        data = response.json()
        logger.info(f"Successfully extracted CHC budget data: {len(data)} records")
        return {"task_name": "chc_budget", "status": "success", "data_count": len(data)}
    except requests.exceptions.RequestException as e:
        logger.error(f"Failed to extract CHC budget data: {e}")
        raise

@task(retries=3, retry_delay_seconds=5)
def pcn_budget(endpoint: str = None) -> Dict[str, Any]:
    """
    Extract PCN budget data from PCD API.
    """
    url = endpoint or f"{PCD_API_BASE_URL}/pcn-budget"
    logger.info(f"Extracting PCN budget data from: {url}")
    
    try:
        response = requests.get(url, timeout=30)
        response.raise_for_status()
        data = response.json()
        logger.info(f"Successfully extracted PCN budget data: {len(data)} records")
        return {"task_name": "pcn_budget", "status": "success", "data_count": len(data)}
    except requests.exceptions.RequestException as e:
        logger.error(f"Failed to extract PCN budget data: {e}")
        raise

@task(retries=3, retry_delay_seconds=5)
def nppcc_budget(endpoint: str = None) -> Dict[str, Any]:
    """
    Extract NPPCC budget data from PCD API.
    """
    url = endpoint or f"{PCD_API_BASE_URL}/nppcc-budget"
    logger.info(f"Extracting NPPCC budget data from: {url}")
    
    try:
        response = requests.get(url, timeout=30)
        response.raise_for_status()
        data = response.json()
        logger.info(f"Successfully extracted NPPCC budget data: {len(data)} records")
        return {"task_name": "nppcc_budget", "status": "success", "data_count": len(data)}
    except requests.exceptions.RequestException as e:
        logger.error(f"Failed to extract NPPCC budget data: {e}")
        raise

@task(retries=3, retry_delay_seconds=10)
def pcd_file_upload(job_template_file: str = "pcd_job.yaml", 
                   phase2_results: List[Dict[str, Any]] = None) -> Dict[str, Any]:
    """
    Upload and process PCD files using Kubernetes job.
    """
    logger.info(f"Uploading and processing PCD files using job template: {job_template_file}")
    
    # Log phase 2 completion results
    if phase2_results:
        for result in phase2_results:
            logger.info(f"Phase 2 task completed: {result.get('task_name', 'unknown')}")
    
    try:
        # In a real implementation, this would use Kubernetes Python client
        # For demonstration, we'll simulate with a shell command
        result = subprocess.run(
            ["kubectl", "apply", "-f", job_template_file],
            capture_output=True,
            text=True,
            check=True
        )
        logger.info(f"PCD file upload Kubernetes job created: {result.stdout}")
        
        # Simulate waiting for job completion
        time.sleep(3)
        
        # Check job status (simplified)
        status_result = subprocess.run(
            ["kubectl", "get", "jobs", "-o", "jsonpath={.items[0].status.succeeded}"],
            capture_output=True,
            text=True
        )
        
        if status_result.returncode == 0 and status_result.stdout.strip() == "1":
            logger.info("PCD file upload completed successfully")
            return {"status": "success", "message": "PCD files uploaded and processed"}
        else:
            logger.error("PCD file upload failed")
            return {"status": "failed", "message": "PCD file upload job failed"}
            
    except subprocess.CalledProcessError as e:
        logger.error(f"Failed to run PCD file upload Kubernetes job: {e}")
        raise
    except Exception as e:
        logger.error(f"Error during PCD file upload: {e}")
        raise

@task
def etl_notification(pipeline_status: str, execution_details: Dict[str, Any]) -> bool:
    """
    Send email notification based on pipeline execution results.
    """
    logger.info(f"Sending ETL notification for pipeline status: {pipeline_status}")
    
    try:
        # Create email message
        msg = MIMEMultipart()
        msg["From"] = EMAIL_CONFIG["sender_email"]
        msg["To"] = EMAIL_CONFIG["receiver_email"]
        msg["Subject"] = f"PCD ETL Pipeline - {pipeline_status.upper()}"
        
        # Create email body
        body = f"""
        PCD ETL Pipeline Execution Report
        
        Status: {pipeline_status}
        Execution Time: {execution_details.get('execution_time', 'Unknown')}
        Total Tasks: {execution_details.get('total_tasks', 0)}
        Successful Tasks: {execution_details.get('successful_tasks', 0)}
        Failed Tasks: {execution_details.get('failed_tasks', 0)}
        
        Details:
        {execution_details.get('details', 'No additional details available')}
        
        This is an automated notification from the PCD ETL Pipeline.
        """
        
        msg.attach(MIMEText(body, "plain"))
        
        # Send email
        with smtplib.SMTP(EMAIL_CONFIG["smtp_server"], EMAIL_CONFIG["smtp_port"]) as server:
            server.starttls()
            server.login(EMAIL_CONFIG["username"], EMAIL_CONFIG["password"])
            server.send_message(msg)
        
        logger.info("ETL notification email sent successfully")
        return True
        
    except Exception as e:
        logger.error(f"Failed to send ETL notification: {e}")
        # Don't raise - notification failure shouldn't fail the whole pipeline
        return False

@flow(name="pcd-etl", log_prints=True)
def pcd_etl_flow():
    """
    Main ETL pipeline for PCD data with multiple HTTP API calls and Kubernetes job,
    ending with email notification.
    """
    logger.info("Starting PCD ETL Pipeline")
    
    # Track execution details for notification
    execution_details = {
        "start_time": time.time(),
        "total_tasks": 0,
        "successful_tasks": 0,
        "failed_tasks": 0,
        "details": []
    }
    
    try:
        # Step 1: Check PCD SFTP Folder
        sftp_check = check_pcd_sftp_folder.submit()
        sftp_result = sftp_check.result()
        execution_details["total_tasks"] += 1
        if sftp_result:
            execution_details["successful_tasks"] += 1
            execution_details["details"].append("SFTP folder check: SUCCESS")
        else:
            execution_details["failed_tasks"] += 1
            execution_details["details"].append("SFTP folder check: FAILED")
            raise Exception("SFTP folder check failed")
        
        # Step 2: Check PCD Shared Folder (depends on SFTP check)
        shared_folder_check = check_pcd_shared_folder.submit()
        shared_result = shared_folder_check.result()
        execution_details["total_tasks"] += 1
        if shared_result:
            execution_details["successful_tasks"] += 1
            execution_details["details"].append("Shared folder check: SUCCESS")
        else:
            execution_details["failed_tasks"] += 1
            execution_details["details"].append("Shared folder check: FAILED")
            raise Exception("Shared folder check failed")
        
        # Step 3: Start PCD Extract Phase 1 (depends on shared folder check)
        extract_phase1 = start_pcd_extract_1.submit()
        phase1_result = extract_phase1.result()
        execution_details["total_tasks"] += 1
        execution_details["successful_tasks"] += 1
        execution_details["details"].append("PCD Extract Phase 1: STARTED")
        
        # Phase 1 parallel tasks (all depend on Start_PCD_Extract_1)
        phase1_tasks = []
        
        # Submit all phase 1 tasks in parallel
        financial_expense_task = financial_expense.submit()
        upcc_financial_task = upcc_financial_reporting.submit()
        chc_financial_task = chc_financial_reporting.submit()
        pcn_financial_task = pcn_financial_reporting.submit()
        nppcc_financial_task = nppcc_financial_reporting.submit()
        fiscal_year_task = fiscal_year_reporting_dates.submit()
        upcc_pcps_task = upcc_primary_care_patient_services.submit()
        chc_pcps_task = chc_primary_care_patient_services.submit()
        practitioner_role_task = practitioner_role_mapping.submit()
        status_tracker_task = status_tracker.submit()
        
        # Wait for all phase 1 tasks to complete
        phase1_results = []
        for task_future in [financial_expense_task, upcc_financial_task, chc_financial_task,
                           pcn_financial_task, nppcc_financial_task, fiscal_year_task,
                           upcc_pcps_task, chc_pcps_task, practitioner_role_task,
                           status_tracker_task]:
            try:
                result = task_future.result()
                phase1_results.append(result)
                execution_details["total_tasks"] += 1
                execution_details["successful_tasks"] += 1
                execution_details["details"].append(f"{result.get('task_name', 'unknown')}: SUCCESS")
            except Exception as e:
                execution_details["total_tasks"] += 1
                execution_details["failed_tasks"] += 1
                execution_details["details"].append(f"Phase 1 task failed: {str(e)}")
                # Continue with other tasks even if one fails
        
        # Step 4: Start PCD Extract Phase 2 (depends on all phase 1 tasks)
        extract_phase2 = start_pcd_extract_2.submit(phase1_results)
        phase2_result = extract_phase2.result()
        execution_details["total_tasks"] += 1
        execution_details["successful_tasks"] += 1
        execution_details["details"].append("PCD Extract Phase 2: STARTED")
        
        # Phase 2 parallel tasks (all depend on Start_PCD_Extract_2)
        provincial_risk_task = provincial_risk_tracking.submit()
        decision_log_task = decision_log.submit()
        ha_hierarchy_task = ha_hierarchy.submit()
        hr_records_task = hr_records.submit()
        upcc_budget_task = upcc_budget.submit()
        chc_budget_task = chc_budget.submit()
        pcn_budget_task = pcn_budget.submit()
        nppcc_budget_task = nppcc_budget.submit()
        
        # Wait for all phase 2 tasks to complete
        phase2_results = []
        for task_future in [provincial_risk_task, decision_log_task, ha_hierarchy_task,
                           hr_records_task, upcc_budget_task, chc_budget_task,
                           pcn_budget_task, nppcc_budget_task]:
            try:
                result = task_future.result()
                phase2_results.append(result)
                execution_details["total_tasks"] += 1
                execution_details["successful_tasks"] += 1
                execution_details["details"].append(f"{result.get('task_name', 'unknown')}: SUCCESS")
            except Exception as e:
                execution_details["total_tasks"] += 1
                execution_details["failed_tasks"] += 1
                execution_details["details"].append(f"Phase 2 task failed: {str(e)}")
                # Continue with other tasks even if one fails
        
        # Step 5: PCD File Upload (depends on all phase 2 tasks)
        file_upload_task = pcd_file_upload.submit(phase2_results=phase2_results)
        upload_result = file_upload_task.result()
        execution_details["total_tasks"] += 1
        if upload_result.get("status") == "success":
            execution_details["successful_tasks"] += 1
            execution_details["details"].append("PCD file upload: SUCCESS")
        else:
            execution_details["failed_tasks"] += 1
            execution_details["details"].append("PCD file upload: FAILED")
        
        # Determine final pipeline status
        if execution_details["failed_tasks"] == 0:
            pipeline_status = "success"
            logger.info("PCD ETL Pipeline completed successfully")
        else:
            pipeline_status = "partial_success"
            logger.warning(f"PCD ETL Pipeline completed with {execution_details['failed_tasks']} failures")
        
    except Exception as e:
        pipeline_status = "failed"
        logger.error(f"PCD ETL Pipeline failed: {e}")
        execution_details["details"].append(f"Pipeline failed with error: {str(e)}")
    
    # Calculate execution time
    execution_details["execution_time"] = time.time() - execution_details["start_time"]
    
    # Step 6: Send ETL Notification (always runs regardless of pipeline outcome)
    notification_task = etl_notification.submit(pipeline_status, execution_details)
    notification_result = notification_task.result()
    
    if notification_result:
        logger.info("ETL notification sent successfully")
    else:
        logger.warning("ETL notification failed to send")
    
    logger.info(f"PCD ETL Pipeline completed with status: {pipeline_status}")
    logger.info(f"Execution summary: {execution_details}")
    
    return pipeline_status

if __name__ == "__main__":
    # Schedule deployment would be configured via Prefect deployment CLI or UI
    # Example: prefect deployment build pcd_etl.py:pcd_etl_flow -n pcd-etl-production --cron "0 2 * * *"
    # Start date: 2021-01-01T00:00:00Z, Catchup: False
    
    # Run the flow locally
    result = pcd_etl_flow()
    print(f"Flow completed with result: {result}")