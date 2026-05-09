from prefect import flow, task
from prefect.tasks import kubernetes
from prefect.blocks.notifications import EmailNotification
from prefect.context import get_run_context
import requests
from typing import List, Any
import asyncio
from prefect.logging import get_run_logger

# Kubernetes job tasks
@task
def check_pcd_sftp_folder():
    logger = get_run_logger()
    logger.info("Checking PCD SFTP folder for data availability")
    # Placeholder for Kubernetes job execution
    # In production, use prefect-kubernetes or custom Kubernetes job task
    return True

@task
def check_pcd_shared_folder():
    logger = get_run_logger()
    logger.info("Checking PCD shared folder for data availability")
    # Placeholder for Kubernetes job execution
    return True

@task
def pcd_file_upload():
    logger = get_run_logger()
    logger.info("Uploading and processing PCD files using Kubernetes job")
    # Placeholder for Kubernetes job execution
    return True

# HTTP API call tasks
@task
def financial_expense(endpoint: str):
    logger = get_run_logger()
    logger.info(f"Extracting financial expense data from {endpoint}")
    response = requests.get(endpoint)
    response.raise_for_status()
    return response.json()

@task
def upcc_financial_reporting(endpoint: str):
    logger = get_run_logger()
    logger.info(f"Extracting UPCC financial reporting data from {endpoint}")
    response = requests.get(endpoint)
    response.raise_for_status()
    return response.json()

@task
def chc_financial_reporting(endpoint: str):
    logger = get_run_logger()
    logger.info(f"Extracting CHC financial reporting data from {endpoint}")
    response = requests.get(endpoint)
    response.raise_for_status()
    return response.json()

@task
def pcn_financial_reporting(endpoint: str):
    logger = get_run_logger()
    logger.info(f"Extracting PCN financial reporting data from {endpoint}")
    response = requests.get(endpoint)
    response.raise_for_status()
    return response.json()

@task
def nppcc_financial_reporting(endpoint: str):
    logger = get_run_logger()
    logger.info(f"Extracting NPPCC financial reporting data from {endpoint}")
    response = requests.get(endpoint)
    response.raise_for_status()
    return response.json()

@task
def fiscal_year_reporting_dates(endpoint: str):
    logger = get_run_logger()
    logger.info(f"Extracting fiscal year reporting dates from {endpoint}")
    response = requests.get(endpoint)
    response.raise_for_status()
    return response.json()

@task
def upcc_primary_care_patient_services(endpoint: str):
    logger = get_run_logger()
    logger.info(f"Extracting UPCC primary care patient services data from {endpoint}")
    response = requests.get(endpoint)
    response.raise_for_status()
    return response.json()

@task
def chc_primary_care_patient_services(endpoint: str):
    logger = get_run_logger()
    logger.info(f"Extracting CHC primary care patient services data from {endpoint}")
    response = requests.get(endpoint)
    response.raise_for_status()
    return response.json()

@task
def practitioner_role_mapping(endpoint: str):
    logger = get_run_logger()
    logger.info(f"Extracting practitioner role mapping data from {endpoint}")
    response = requests.get(endpoint)
    response.raise_for_status()
    return response.json()

@task
def status_tracker(endpoint: str):
    logger = get_run_logger()
    logger.info(f"Extracting status tracker data from {endpoint}")
    response = requests.get(endpoint)
    response.raise_for_status()
    return response.json()

@task
def hr_records(endpoint: str):
    logger = get_run_logger()
    logger.info(f"Extracting HR records data from {endpoint}")
    response = requests.get(endpoint)
    response.raise_for_status()
    return response.json()

@task
def provincial_risk_tracking(endpoint: str):
    logger = get_run_logger()
    logger.info(f"Extracting provincial risk tracking data from {endpoint}")
    response = requests.get(endpoint)
    response.raise_for_status()
    return response.json()

@task
def decision_log(endpoint: str):
    logger = get_run_logger()
    logger.info(f"Extracting decision log data from {endpoint}")
    response = requests.get(endpoint)
    response.raise_for_status()
    return response.json()

@task
def ha_hierarchy(endpoint: str):
    logger = get_run_logger()
    logger.info(f"Extracting health authority hierarchy data from {endpoint}")
    response = requests.get(endpoint)
    response.raise_for_status()
    return response.json()

@task
def upcc_budget(endpoint: str):
    logger = get_run_logger()
    logger.info(f"Extracting UPCC budget data from {endpoint}")
    response = requests.get(endpoint)
    response.raise_for_status()
    return response.json()

@task
def chc_budget(endpoint: str):
    logger = get_run_logger()
    logger.info(f"Extracting CHC budget data from {endpoint}")
    response = requests.get(endpoint)
    response.raise_for_status()
    return response.json()

@task
def pcn_budget(endpoint: str):
    logger = get_run_logger()
    logger.info(f"Extracting PCN budget data from {endpoint}")
    response = requests.get(endpoint)
    response.raise_for_status()
    return response.json()

@task
def nppcc_budget(endpoint: str):
    logger = get_run_logger()
    logger.info(f"Extracting NPPCC budget data from {endpoint}")
    response = requests.get(endpoint)
    response.raise_for_status()
    return response.json()

# Extract phase tasks (placeholders for unknown mechanisms)
@task
def start_pcd_extract_1():
    logger = get_run_logger()
    logger.info("Starting first phase of PCD data extraction")
    return True

@task
def start_pcd_extract_2():
    logger = get_run_logger()
    logger.info("Starting second phase of PCD data extraction")
    return True

# Notification task
@task
def etl_notification(success: bool):
    logger = get_run_logger()
    if success:
        message = "PCD ETL pipeline completed successfully"
    else:
        message = "PCD ETL pipeline failed"
    
    logger.info(message)
    # Placeholder for email notification
    # In production, configure EmailNotification block and use it here
    return message

@flow(name="pcd-etl")
def pcd_etl_flow():
    # Configuration - these would typically come from Prefect blocks or environment variables
    endpoints = {
        "financial_expense": "https://api.example.com/financial-expense",
        "upcc_financial_reporting": "https://api.example.com/upcc-financial",
        "chc_financial_reporting": "https://api.example.com/chc-financial",
        "pcn_financial_reporting": "https://api.example.com/pcn-financial",
        "nppcc_financial_reporting": "https://api.example.com/nppcc-financial",
        "fiscal_year_reporting_dates": "https://api.example.com/fiscal-dates",
        "upcc_pcps": "https://api.example.com/upcc-pcps",
        "chc_pcps": "https://api.example.com/chc-pcps",
        "practitioner_role_mapping": "https://api.example.com/practitioner-roles",
        "status_tracker": "https://api.example.com/status-tracker",
        "hr_records": "https://api.example.com/hr-records",
        "provincial_risk_tracking": "https://api.example.com/provincial-risk",
        "decision_log": "https://api.example.com/decision-log",
        "ha_hierarchy": "https://api.example.com/ha-hierarchy",
        "upcc_budget": "https://api.example.com/upcc-budget",
        "chc_budget": "https://api.example.com/chc-budget",
        "pcn_budget": "https://api.example.com/pcn-budget",
        "nppcc_budget": "https://api.example.com/nppcc-budget"
    }
    
    try:
        # Phase 1: Folder checks
        sftp_check = check_pcd_sftp_folder()
        shared_folder_check = check_pcd_shared_folder(wait_for=[sftp_check])
        
        # Start first extraction phase
        extract_1 = start_pcd_extract_1(wait_for=[shared_folder_check])
        
        # Parallel HTTP API calls for first phase
        status_tracker_future = status_tracker.submit(endpoints["status_tracker"], wait_for=[extract_1])
        financial_expense_future = financial_expense.submit(endpoints["financial_expense"], wait_for=[extract_1])
        upcc_financial_future = upcc_financial_reporting.submit(endpoints["upcc_financial_reporting"], wait_for=[extract_1])
        chc_financial_future = chc_financial_reporting.submit(endpoints["chc_financial_reporting"], wait_for=[extract_1])
        pcn_financial_future = pcn_financial_reporting.submit(endpoints["pcn_financial_reporting"], wait_for=[extract_1])
        nppcc_financial_future = nppcc_financial_reporting.submit(endpoints["nppcc_financial_reporting"], wait_for=[extract_1])
        fiscal_year_future = fiscal_year_reporting_dates.submit(endpoints["fiscal_year_reporting_dates"], wait_for=[extract_1])
        upcc_pcps_future = upcc_primary_care_patient_services.submit(endpoints["upcc_pcps"], wait_for=[extract_1])
        chc_pcps_future = chc_primary_care_patient_services.submit(endpoints["chc_pcps"], wait_for=[extract_1])
        practitioner_role_future = practitioner_role_mapping.submit(endpoints["practitioner_role_mapping"], wait_for=[extract_1])
        
        # Gather results from first phase
        phase1_results = asyncio.run(asyncio.gather(
            status_tracker_future.result(),
            financial_expense_future.result(),
            upcc_financial_future.result(),
            chc_financial_future.result(),
            pcn_financial_future.result(),
            nppcc_financial_future.result(),
            fiscal_year_future.result(),
            upcc_pcps_future.result(),
            chc_pcps_future.result(),
            practitioner_role_future.result()
        ))
        
        # Start second extraction phase
        extract_2 = start_pcd_extract_2(wait_for=phase1_results)
        
        # Parallel HTTP API calls for second phase
        provincial_risk_future = provincial_risk_tracking.submit(endpoints["provincial_risk_tracking"], wait_for=[extract_2])
        decision_log_future = decision_log.submit(endpoints["decision_log"], wait_for=[extract_2])
        ha_hierarchy_future = ha_hierarchy.submit(endpoints["ha_hierarchy"], wait_for=[extract_2])
        hr_records_future = hr_records.submit(endpoints["hr_records"], wait_for=[extract_2])
        upcc_budget_future = upcc_budget.submit(endpoints["upcc_budget"], wait_for=[extract_2])
        chc_budget_future = chc_budget.submit(endpoints["chc_budget"], wait_for=[extract_2])
        pcn_budget_future = pcn_budget.submit(endpoints["pcn_budget"], wait_for=[extract_2])
        nppcc_budget_future = nppcc_budget.submit(endpoints["nppcc_budget"], wait_for=[extract_2])
        
        # Gather results from second phase
        phase2_results = asyncio.run(asyncio.gather(
            provincial_risk_future.result(),
            decision_log_future.result(),
            ha_hierarchy_future.result(),
            hr_records_future.result(),
            upcc_budget_future.result(),
            chc_budget_future.result(),
            pcn_budget_future.result(),
            nppcc_budget_future.result()
        ))
        
        # File upload and processing
        upload_result = pcd_file_upload(wait_for=phase2_results)
        
        # Send success notification
        notification = etl_notification(True, wait_for=[upload_result])
        return True
        
    except Exception as e:
        # Send failure notification
        etl_notification(False)
        raise e

if __name__ == "__main__":
    # For local execution
    # Deployment scheduling would be configured via Prefect UI/API
    # Start date: 2021-01-01T00:00:00Z, Catchup: False
    pcd_etl_flow()