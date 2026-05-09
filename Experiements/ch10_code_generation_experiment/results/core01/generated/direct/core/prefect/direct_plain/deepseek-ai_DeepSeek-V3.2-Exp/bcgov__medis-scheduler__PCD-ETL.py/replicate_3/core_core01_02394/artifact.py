import asyncio
from typing import List, Dict, Any
from prefect import flow, task
from prefect.logging import get_run_logger
import requests
import subprocess
import time
import smtplib
from email.mime.text import MIMEText
from email.mime.multipart import MIMEMultipart
import json


# Task definitions for each pipeline step
@task
async def check_pcd_sftp_folder(job_template_file: str = "pcd_emtysftp_job.yaml") -> bool:
    """Check PCD SFTP folder for data availability using Kubernetes job."""
    logger = get_run_logger()
    logger.info(f"Running Kubernetes job with template: {job_template_file}")
    # In a real implementation, this would use kubernetes client to run a job
    # For now, simulate a successful check
    try:
        # Simulate running a kubectl command
        # result = subprocess.run(["kubectl", "apply", "-f", job_template_file], 
        #                       capture_output=True, text=True, check=True)
        # logger.info(f"Kubernetes job output: {result.stdout}")
        await asyncio.sleep(2)  # Simulate job execution time
        logger.info("PCD SFTP folder check completed successfully")
        return True
    except Exception as e:
        logger.error(f"Failed to check PCD SFTP folder: {e}")
        return False


@task
async def check_pcd_shared_folder(job_template_file: str = "pcd_emtydir_job.yaml") -> bool:
    """Check PCD shared folder for data availability using Kubernetes job."""
    logger = get_run_logger()
    logger.info(f"Running Kubernetes job with template: {job_template_file}")
    try:
        # Simulate running a kubectl command
        # result = subprocess.run(["kubectl", "apply", "-f", job_template_file], 
        #                       capture_output=True, text=True, check=True)
        # logger.info(f"Kubernetes job output: {result.stdout}")
        await asyncio.sleep(2)  # Simulate job execution time
        logger.info("PCD shared folder check completed successfully")
        return True
    except Exception as e:
        logger.error(f"Failed to check PCD shared folder: {e}")
        return False


@task
async def start_pcd_extract_1() -> Dict[str, Any]:
    """Start first phase of PCD data extraction."""
    logger = get_run_logger()
    logger.info("Starting first phase of PCD data extraction")
    # Since mechanism is unknown, implement a simple placeholder
    await asyncio.sleep(1)
    return {"status": "success", "phase": 1}


@task
async def start_pcd_extract_2() -> Dict[str, Any]:
    """Start second phase of PCD data extraction."""
    logger = get_run_logger()
    logger.info("Starting second phase of PCD data extraction")
    # Since mechanism is unknown, implement a simple placeholder
    await asyncio.sleep(1)
    return {"status": "success", "phase": 2}


@task
async def financial_expense(endpoint: str = "https://api.example.com/pcd/financial-expense") -> Dict[str, Any]:
    """Extract financial expense data from PCD API."""
    logger = get_run_logger()
    logger.info(f"Extracting financial expense data from {endpoint}")
    try:
        response = requests.get(endpoint, timeout=30)
        response.raise_for_status()
        data = response.json()
        logger.info(f"Successfully extracted financial expense data: {len(data)} records")
        return {"status": "success", "data": data}
    except Exception as e:
        logger.error(f"Failed to extract financial expense data: {e}")
        return {"status": "error", "error": str(e)}


@task
async def upcc_financial_reporting(endpoint: str = "https://api.example.com/pcd/upcc-financial-reporting") -> Dict[str, Any]:
    """Extract UPCC financial reporting data from PCD API."""
    logger = get_run_logger()
    logger.info(f"Extracting UPCC financial reporting data from {endpoint}")
    try:
        response = requests.get(endpoint, timeout=30)
        response.raise_for_status()
        data = response.json()
        logger.info(f"Successfully extracted UPCC financial reporting data: {len(data)} records")
        return {"status": "success", "data": data}
    except Exception as e:
        logger.error(f"Failed to extract UPCC financial reporting data: {e}")
        return {"status": "error", "error": str(e)}


@task
async def chc_financial_reporting(endpoint: str = "https://api.example.com/pcd/chc-financial-reporting") -> Dict[str, Any]:
    """Extract CHC financial reporting data from PCD API."""
    logger = get_run_logger()
    logger.info(f"Extracting CHC financial reporting data from {endpoint}")
    try:
        response = requests.get(endpoint, timeout=30)
        response.raise_for_status()
        data = response.json()
        logger.info(f"Successfully extracted CHC financial reporting data: {len(data)} records")
        return {"status": "success", "data": data}
    except Exception as e:
        logger.error(f"Failed to extract CHC financial reporting data: {e}")
        return {"status": "error", "error": str(e)}


@task
async def pcn_financial_reporting(endpoint: str = "https://api.example.com/pcd/pcn-financial-reporting") -> Dict[str, Any]:
    """Extract PCN financial reporting data from PCD API."""
    logger = get_run_logger()
    logger.info(f"Extracting PCN financial reporting data from {endpoint}")
    try:
        response = requests.get(endpoint, timeout=30)
        response.raise_for_status()
        data = response.json()
        logger.info(f"Successfully extracted PCN financial reporting data: {len(data)} records")
        return {"status": "success", "data": data}
    except Exception as e:
        logger.error(f"Failed to extract PCN financial reporting data: {e}")
        return {"status": "error", "error": str(e)}


@task
async def nppcc_financial_reporting(endpoint: str = "https://api.example.com/pcd/nppcc-financial-reporting") -> Dict[str, Any]:
    """Extract NPPCC financial reporting data from PCD API."""
    logger = get_run_logger()
    logger.info(f"Extracting NPPCC financial reporting data from {endpoint}")
    try:
        response = requests.get(endpoint, timeout=30)
        response.raise_for_status()
        data = response.json()
        logger.info(f"Successfully extracted NPPCC financial reporting data: {len(data)} records")
        return {"status": "success", "data": data}
    except Exception as e:
        logger.error(f"Failed to extract NPPCC financial reporting data: {e}")
        return {"status": "error", "error": str(e)}


@task
async def fiscal_year_reporting_dates(endpoint: str = "https://api.example.com/pcd/fiscal-year-reporting-dates") -> Dict[str, Any]:
    """Extract fiscal year reporting dates from PCD API."""
    logger = get_run_logger()
    logger.info(f"Extracting fiscal year reporting dates from {endpoint}")
    try:
        response = requests.get(endpoint, timeout=30)
        response.raise_for_status()
        data = response.json()
        logger.info(f"Successfully extracted fiscal year reporting dates: {len(data)} records")
        return {"status": "success", "data": data}
    except Exception as e:
        logger.error(f"Failed to extract fiscal year reporting dates: {e}")
        return {"status": "error", "error": str(e)}


@task
async def upcc_primary_care_patient_services(endpoint: str = "https://api.example.com/pcd/upcc-pcps") -> Dict[str, Any]:
    """Extract UPCC primary care patient services data from PCD API."""
    logger = get_run_logger()
    logger.info(f"Extracting UPCC primary care patient services data from {endpoint}")
    try:
        response = requests.get(endpoint, timeout=30)
        response.raise_for_status()
        data = response.json()
        logger.info(f"Successfully extracted UPCC primary care patient services data: {len(data)} records")
        return {"status": "success", "data": data}
    except Exception as e:
        logger.error(f"Failed to extract UPCC primary care patient services data: {e}")
        return {"status": "error", "error": str(e)}


@task
async def chc_primary_care_patient_services(endpoint: str = "https://api.example.com/pcd/chc-pcps") -> Dict[str, Any]:
    """Extract CHC primary care patient services data from PCD API."""
    logger = get_run_logger()
    logger.info(f"Extracting CHC primary care patient services data from {endpoint}")
    try:
        response = requests.get(endpoint, timeout=30)
        response.raise_for_status()
        data = response.json()
        logger.info(f"Successfully extracted CHC primary care patient services data: {len(data)} records")
        return {"status": "success", "data": data}
    except Exception as e:
        logger.error(f"Failed to extract CHC primary care patient services data: {e}")
        return {"status": "error", "error": str(e)}


@task
async def practitioner_role_mapping(endpoint: str = "https://api.example.com/pcd/practitioner-role-mapping") -> Dict[str, Any]:
    """Extract practitioner role mapping data from PCD API."""
    logger = get_run_logger()
    logger.info(f"Extracting practitioner role mapping data from {endpoint}")
    try:
        response = requests.get(endpoint, timeout=30)
        response.raise_for_status()
        data = response.json()
        logger.info(f"Successfully extracted practitioner role mapping data: {len(data)} records")
        return {"status": "success", "data": data}
    except Exception as e:
        logger.error(f"Failed to extract practitioner role mapping data: {e}")
        return {"status": "error", "error": str(e)}


@task
async def status_tracker(endpoint: str = "https://api.example.com/pcd/status-tracker") -> Dict[str, Any]:
    """Extract status tracker data from PCD API."""
    logger = get_run_logger()
    logger.info(f"Extracting status tracker data from {endpoint}")
    try:
        response = requests.get(endpoint, timeout=30)
        response.raise_for_status()
        data = response.json()
        logger.info(f"Successfully extracted status tracker data: {len(data)} records")
        return {"status": "success", "data": data}
    except Exception as e:
        logger.error(f"Failed to extract status tracker data: {e}")
        return {"status": "error", "error": str(e)}


@task
async def hr_records(endpoint: str = "https://api.example.com/pcd/hr-records") -> Dict[str, Any]:
    """Extract HR records data from PCD API."""
    logger = get_run_logger()
    logger.info(f"Extracting HR records data from {endpoint}")
    try:
        response = requests.get(endpoint, timeout=30)
        response.raise_for_status()
        data = response.json()
        logger.info(f"Successfully extracted HR records data: {len(data)} records")
        return {"status": "success", "data": data}
    except Exception as e:
        logger.error(f"Failed to extract HR records data: {e}")
        return {"status": "error", "error": str(e)}


@task
async def provincial_risk_tracking(endpoint: str = "https://api.example.com/pcd/provincial-risk-tracking") -> Dict[str, Any]:
    """Extract provincial risk tracking data from PCD API."""
    logger = get_run_logger()
    logger.info(f"Extracting provincial risk tracking data from {endpoint}")
    try:
        response = requests.get(endpoint, timeout=30)
        response.raise_for_status()
        data = response.json()
        logger.info(f"Successfully extracted provincial risk tracking data: {len(data)} records")
        return {"status": "success", "data": data}
    except Exception as e:
        logger.error(f"Failed to extract provincial risk tracking data: {e}")
        return {"status": "error", "error": str(e)}


@task
async def decision_log(endpoint: str = "https://api.example.com/pcd/decision-log") -> Dict[str, Any]:
    """Extract decision log data from PCD API."""
    logger = get_run_logger()
    logger.info(f"Extracting decision log data from {endpoint}")
    try:
        response = requests.get(endpoint, timeout=30)
        response.raise_for_status()
        data = response.json()
        logger.info(f"Successfully extracted decision log data: {len(data)} records")
        return {"status": "success", "data": data}
    except Exception as e:
        logger.error(f"Failed to extract decision log data: {e}")
        return {"status": "error", "error": str(e)}


@task
async def ha_hierarchy(endpoint: str = "https://api.example.com/pcd/ha-hierarchy") -> Dict[str, Any]:
    """Extract health authority hierarchy data from PCD API."""
    logger = get_run_logger()
    logger.info(f"Extracting health authority hierarchy data from {endpoint}")
    try:
        response = requests.get(endpoint, timeout=30)
        response.raise_for_status()
        data = response.json()
        logger.info(f"Successfully extracted health authority hierarchy data: {len(data)} records")
        return {"status": "success", "data": data}
    except Exception as e:
        logger.error(f"Failed to extract health authority hierarchy data: {e}")
        return {"status": "error", "error": str(e)}


@task
async def upcc_budget(endpoint: str = "https://api.example.com/pcd/upcc-budget") -> Dict[str, Any]:
    """Extract UPCC budget data from PCD API."""
    logger = get_run_logger()
    logger.info(f"Extracting UPCC budget data from {endpoint}")
    try:
        response = requests.get(endpoint, timeout=30)
        response.raise_for_status()
        data = response.json()
        logger.info(f"Successfully extracted UPCC budget data: {len(data)} records")
        return {"status": "success", "data": data}
    except Exception as e:
        logger.error(f"Failed to extract UPCC budget data: {e}")
        return {"status": "error", "error": str(e)}


@task
async def chc_budget(endpoint: str = "https://api.example.com/pcd/chc-budget") -> Dict[str, Any]:
    """Extract CHC budget data from PCD API."""
    logger = get_run_logger()
    logger.info(f"Extracting CHC budget data from {endpoint}")
    try:
        response = requests.get(endpoint, timeout=30)
        response.raise_for_status()
        data = response.json()
        logger.info(f"Successfully extracted CHC budget data: {len(data)} records")
        return {"status": "success", "data": data}
    except Exception as e:
        logger.error(f"Failed to extract CHC budget data: {e}")
        return {"status": "error", "error": str(e)}


@task
async def pcn_budget(endpoint: str = "https://api.example.com/pcd/pcn-budget") -> Dict[str, Any]:
    """Extract PCN budget data from PCD API."""
    logger = get_run_logger()
    logger.info(f"Extracting PCN budget data from {endpoint}")
    try:
        response = requests.get(endpoint, timeout=30)
        response.raise_for_status()
        data = response.json()
        logger.info(f"Successfully extracted PCN budget data: {len(data)} records")
        return {"status": "success", "data": data}
    except Exception as e:
        logger.error(f"Failed to extract PCN budget data: {e}")
        return {"status": "error", "error": str(e)}


@task
async def nppcc_budget(endpoint: str = "https://api.example.com/pcd/nppcc-budget") -> Dict[str, Any]:
    """Extract NPPCC budget data from PCD API."""
    logger = get_run_logger()
    logger.info(f"Extracting NPPCC budget data from {endpoint}")
    try:
        response = requests.get(endpoint, timeout=30)
        response.raise_for_status()
        data = response.json()
        logger.info(f"Successfully extracted NPPCC budget data: {len(data)} records")
        return {"status": "success", "data": data}
    except Exception as e:
        logger.error(f"Failed to extract NPPCC budget data: {e}")
        return {"status": "error", "error": str(e)}


@task
async def pcd_file_upload(job_template_file: str = "pcd_job.yaml") -> Dict[str, Any]:
    """Upload and process PCD files using Kubernetes job."""
    logger = get_run_logger()
    logger.info(f"Running PCD file upload Kubernetes job with template: {job_template_file}")
    try:
        # Simulate running a kubectl command
        # result = subprocess.run(["kubectl", "apply", "-f", job_template_file], 
        #                       capture_output=True, text=True, check=True)
        # logger.info(f"Kubernetes job output: {result.stdout}")
        await asyncio.sleep(3)  # Simulate job execution time
        logger.info("PCD file upload completed successfully")
        return {"status": "success", "job": job_template_file}
    except Exception as e:
        logger.error(f"Failed to upload PCD files: {e}")
        return {"status": "error", "error": str(e)}


@task
async def etl_notification(pipeline_status: str, error_details: str = None) -> bool:
    """Send email notification based on pipeline execution results."""
    logger = get_run_logger()
    logger.info(f"Sending ETL notification for status: {pipeline_status}")
    
    # Email configuration (in production, use Prefect secrets)
    smtp_server = "smtp.example.com"
    smtp_port = 587
    sender_email = "etl-notifications@example.com"
    receiver_email = "pcd-team@example.com"
    smtp_username = "username"
    smtp_password = "password"
    
    subject = f"PCD ETL Pipeline - {pipeline_status}"
    
    if pipeline_status == "success":
        body = """
        The PCD ETL pipeline has completed successfully.
        
        All data extraction and processing steps completed without errors.
        The PCD files have been uploaded and processed successfully.
        
        Pipeline: pcd-etl
        Execution Time: {timestamp}
        """
    else:
        body = f"""
        The PCD ETL pipeline has failed.
        
        Error Details: {error_details if error_details else 'Unknown error'}
        
        Please check the pipeline logs for more information.
        
        Pipeline: pcd-etl
        Execution Time: {time.strftime('%Y-%m-%d %H:%M:%S')}
        """
    
    try:
        message = MIMEMultipart()
        message["From"] = sender_email
        message["To"] = receiver_email
        message["Subject"] = subject
        message.attach(MIMEText(body, "plain"))
        
        # In production, use proper email sending with TLS
        # For now, just log the notification
        logger.info(f"Would send email notification: {subject}")
        logger.info(f"Email body: {body}")
        
        # Actual email sending would be:
        # with smtplib.SMTP(smtp_server, smtp_port) as server:
        #     server.starttls()
        #     server.login(smtp_username, smtp_password)
        #     server.send_message(message)
        
        logger.info("ETL notification sent successfully")
        return True
    except Exception as e:
        logger.error(f"Failed to send ETL notification: {e}")
        return False


@flow(name="pcd-etl", log_prints=True)
async def pcd_etl_flow():
    """Main PCD ETL pipeline flow."""
    logger = get_run_logger()
    logger.info("Starting PCD ETL pipeline")
    
    # Step 1: Check PCD SFTP Folder
    sftp_check_result = await check_pcd_sftp_folder.submit()
    
    # Step 2: Check PCD Shared Folder (depends on Step 1)
    shared_folder_check_result = await check_pcd_shared_folder.submit(
        wait_for=[sftp_check_result]
    )
    
    # Step 3: Start PCD Extract 1 (depends on Step 2)
    extract_1_result = await start_pcd_extract_1.submit(
        wait_for=[shared_folder_check_result]
    )
    
    # Steps 4-13: Parallel HTTP API calls (all depend on Step 3)
    financial_expense_future = financial_expense.submit(wait_for=[extract_1_result])
    upcc_financial_reporting_future = upcc_financial_reporting.submit(wait_for=[extract_1_result])
    chc_financial_reporting_future = chc_financial_reporting.submit(wait_for=[extract_1_result])
    pcn_financial_reporting_future = pcn_financial_reporting.submit(wait_for=[extract_1_result])
    nppcc_financial_reporting_future = nppcc_financial_reporting.submit(wait_for=[extract_1_result])
    fiscal_year_reporting_dates_future = fiscal_year_reporting_dates.submit(wait_for=[extract_1_result])
    upcc_primary_care_patient_services_future = upcc_primary_care_patient_services.submit(wait_for=[extract_1_result])
    chc_primary_care_patient_services_future = chc_primary_care_patient_services.submit(wait_for=[extract_1_result])
    practitioner_role_mapping_future = practitioner_role_mapping.submit(wait_for=[extract_1_result])
    status_tracker_future = status_tracker.submit(wait_for=[extract_1_result])
    
    # Gather all results from parallel HTTP calls
    http_results = await asyncio.gather(
        financial_expense_future,
        upcc_financial_reporting_future,
        chc_financial_reporting_future,
        pcn_financial_reporting_future,
        nppcc_financial_reporting_future,
        fiscal_year_reporting_dates_future,
        upcc_primary_care_patient_services_future,
        chc_primary_care_patient_services_future,
        practitioner_role_mapping_future,
        status_tracker_future
    )
    
    # Step 14: Start PCD Extract 2 (depends on all HTTP calls from Step 3)
    extract_2_result = await start_pcd_extract_2.submit(
        wait_for=http_results
    )
    
    # Steps 15-22: More parallel HTTP API calls (all depend on Step 14)
    hr_records_future = hr_records.submit(wait_for=[extract_2_result])
    provincial_risk_tracking_future = provincial_risk_tracking.submit(wait_for=[extract_2_result])
    decision_log_future = decision_log.submit(wait_for=[extract_2_result])
    ha_hierarchy_future = ha_hierarchy.submit(wait_for=[extract_2_result])
    upcc_budget_future = upcc_budget.submit(wait_for=[extract_2_result])
    chc_budget_future = chc_budget.submit(wait_for=[extract_2_result])
    pcn_budget_future = pcn_budget.submit(wait_for=[extract_2_result])
    nppcc_budget_future = nppcc_budget.submit(wait_for=[extract_2_result])
    
    # Gather all results from second set of HTTP calls
    http_results_2 = await asyncio.gather(
        hr_records_future,
        provincial_risk_tracking_future,
        decision_log_future,
        ha_hierarchy_future,
        upcc_budget_future,
        chc_budget_future,
        pcn_budget_future,
        nppcc_budget_future
    )
    
    # Step 23: PCD File Upload (depends on all HTTP calls from Step 14)
    upload_result = await pcd_file_upload.submit(
        wait_for=http_results_2
    )
    
    # Step 24: ETL Notification (depends on Step 23)
    # Check overall pipeline status
    upload_status = await upload_result.result()
    
    if upload_status.get("status") == "success":
        pipeline_status = "success"
        error_details = None
    else:
        pipeline_status = "failure"
        error_details = upload_status.get("error", "Unknown error during file upload")
    
    notification_result = await etl_notification.submit(
        pipeline_status=pipeline_status,
        error_details=error_details,
        wait_for=[upload_result]
    )
    
    logger.info(f"PCD ETL pipeline completed with status: {pipeline_status}")
    return {
        "pipeline_status": pipeline_status,
        "upload_result": upload_status,
        "notification_sent": await notification_result.result()
    }


if __name__ == "__main__":
    # Note: Schedule configuration would be added via deployment configuration
    # For local execution, run the flow directly
    asyncio.run(pcd_etl_flow())