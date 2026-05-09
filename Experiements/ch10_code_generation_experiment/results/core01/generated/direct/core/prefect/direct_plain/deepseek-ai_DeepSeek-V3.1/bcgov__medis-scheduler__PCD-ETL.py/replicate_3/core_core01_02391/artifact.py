from prefect import flow, task
from prefect.tasks import task_inputs
from prefect.utilities.annotations import allow_failure
from typing import List, Any
import requests
from prefect.blocks.kubernetes import KubernetesClusterConfig
from prefect.blocks.system import Secret
from prefect.blocks.notifications import EmailNotificationBlock
import asyncio
from prefect import get_run_logger

@task
def check_pcd_sftp_folder():
    logger = get_run_logger()
    # Placeholder for Kubernetes job execution
    # In production, use KubernetesClusterConfig and job template
    logger.info("Checking PCD SFTP folder via Kubernetes job")
    # Simulate job execution
    return True

@task
def check_pcd_shared_folder():
    logger = get_run_logger()
    # Placeholder for Kubernetes job execution
    logger.info("Checking PCD shared folder via Kubernetes job")
    # Simulate job execution
    return True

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

@task
def financial_expense():
    logger = get_run_logger()
    endpoint = Secret.load("pcd-financial-expense-url").get()
    response = requests.get(endpoint)
    response.raise_for_status()
    logger.info("Extracted financial expense data")
    return response.json()

@task
def upcc_financial_reporting():
    logger = get_run_logger()
    endpoint = Secret.load("pcd-upcc-financial-reporting-url").get()
    response = requests.get(endpoint)
    response.raise_for_status()
    logger.info("Extracted UPCC financial reporting data")
    return response.json()

@task
def chc_financial_reporting():
    logger = get_run_logger()
    endpoint = Secret.load("pcd-chc-financial-reporting-url").get()
    response = requests.get(endpoint)
    response.raise_for_status()
    logger.info("Extracted CHC financial reporting data")
    return response.json()

@task
def pcn_financial_reporting():
    logger = get_run_logger()
    endpoint = Secret.load("pcd-pcn-financial-reporting-url").get()
    response = requests.get(endpoint)
    response.raise_for_status()
    logger.info("Extracted PCN financial reporting data")
    return response.json()

@task
def nppcc_financial_reporting():
    logger = get_run_logger()
    endpoint = Secret.load("pcd-nppcc-financial-reporting-url").get()
    response = requests.get(endpoint)
    response.raise_for_status()
    logger.info("Extracted NPPCC financial reporting data")
    return response.json()

@task
def fiscal_year_reporting_dates():
    logger = get_run_logger()
    endpoint = Secret.load("pcd-fiscal-year-reporting-dates-url").get()
    response = requests.get(endpoint)
    response.raise_for_status()
    logger.info("Extracted fiscal year reporting dates")
    return response.json()

@task
def upcc_primary_care_patient_services():
    logger = get_run_logger()
    endpoint = Secret.load("pcd-upcc-pcps-url").get()
    response = requests.get(endpoint)
    response.raise_for_status()
    logger.info("Extracted UPCC primary care patient services data")
    return response.json()

@task
def chc_primary_care_patient_services():
    logger = get_run_logger()
    endpoint = Secret.load("pcd-chc-pcps-url").get()
    response = requests.get(endpoint)
    response.raise_for_status()
    logger.info("Extracted CHC primary care patient services data")
    return response.json()

@task
def practitioner_role_mapping():
    logger = get_run_logger()
    endpoint = Secret.load("pcd-practitioner-role-mapping-url").get()
    response = requests.get(endpoint)
    response.raise_for_status()
    logger.info("Extracted practitioner role mapping data")
    return response.json()

@task
def status_tracker():
    logger = get_run_logger()
    endpoint = Secret.load("pcd-status-tracker-url").get()
    response = requests.get(endpoint)
    response.raise_for_status()
    logger.info("Extracted status tracker data")
    return response.json()

@task
def hr_records():
    logger = get_run_logger()
    endpoint = Secret.load("pcd-hr-records-url").get()
    response = requests.get(endpoint)
    response.raise_for_status()
    logger.info("Extracted HR records data")
    return response.json()

@task
def provincial_risk_tracking():
    logger = get_run_logger()
    endpoint = Secret.load("pcd-provincial-risk-tracking-url").get()
    response = requests.get(endpoint)
    response.raise_for_status()
    logger.info("Extracted provincial risk tracking data")
    return response.json()

@task
def decision_log():
    logger = get_run_logger()
    endpoint = Secret.load("pcd-decision-log-url").get()
    response = requests.get(endpoint)
    response.raise_for_status()
    logger.info("Extracted decision log data")
    return response.json()

@task
def ha_hierarchy():
    logger = get_run_logger()
    endpoint = Secret.load("pcd-ha-hierarchy-url").get()
    response = requests.get(endpoint)
    response.raise_for_status()
    logger.info("Extracted health authority hierarchy data")
    return response.json()

@task
def uppc_budget():
    logger = get_run_logger()
    endpoint = Secret.load("pcd-upcc-budget-url").get()
    response = requests.get(endpoint)
    response.raise_for_status()
    logger.info("Extracted UPCC budget data")
    return response.json()

@task
def chc_budget():
    logger = get_run_logger()
    endpoint = Secret.load("pcd-chc-budget-url").get()
    response = requests.get(endpoint)
    response.raise_for_status()
    logger.info("Extracted CHC budget data")
    return response.json()

@task
def pcn_budget():
    logger = get_run_logger()
    endpoint = Secret.load("pcd-pcn-budget-url").get()
    response = requests.get(endpoint)
    response.raise_for_status()
    logger.info("Extracted PCN budget data")
    return response.json()

@task
def nppcc_budget():
    logger = get_run_logger()
    endpoint = Secret.load("pcd-nppcc-budget-url").get()
    response = requests.get(endpoint)
    response.raise_for_status()
    logger.info("Extracted NPPCC budget data")
    return response.json()

@task
def pcd_file_upload():
    logger = get_run_logger()
    # Placeholder for Kubernetes job execution
    logger.info("Uploading and processing PCD files via Kubernetes job")
    # Simulate job execution
    return True

@task
def etl_notification(success: bool):
    logger = get_run_logger()
    if success:
        message = "PCD ETL pipeline completed successfully"
    else:
        message = "PCD ETL pipeline failed"
    
    try:
        email_block = EmailNotificationBlock.load("pcd-etl-notifications")
        email_block.notify(subject="PCD ETL Pipeline Status", body=message)
        logger.info("Email notification sent")
    except Exception as e:
        logger.error(f"Failed to send email notification: {e}")
    
    return success

@flow(name="pcd-etl", retries=2, retry_delay_seconds=60)
def pcd_etl_flow():
    # Initial folder checks
    sftp_check = check_pcd_sftp_folder.submit()
    shared_folder_check = check_pcd_shared_folder.submit(wait_for=[sftp_check])
    
    # First extraction phase
    extract_1 = start_pcd_extract_1.submit(wait_for=[shared_folder_check])
    
    # Parallel API calls for first phase
    financial_expense_future = financial_expense.submit(wait_for=[extract_1])
    upcc_financial_future = upcc_financial_reporting.submit(wait_for=[extract_1])
    chc_financial_future = chc_financial_reporting.submit(wait_for=[extract_1])
    pcn_financial_future = pcn_financial_reporting.submit(wait_for=[extract_1])
    nppcc_financial_future = nppcc_financial_reporting.submit(wait_for=[extract_1])
    fiscal_year_future = fiscal_year_reporting_dates.submit(wait_for=[extract_1])
    upcc_pcps_future = upcc_primary_care_patient_services.submit(wait_for=[extract_1])
    chc_pcps_future = chc_primary_care_patient_services.submit(wait_for=[extract_1])
    practitioner_role_future = practitioner_role_mapping.submit(wait_for=[extract_1])
    status_tracker_future = status_tracker.submit(wait_for=[extract_1])
    
    # Wait for all first phase tasks to complete
    phase1_results = asyncio.run(asyncio.gather(
        financial_expense_future.result(),
        upcc_financial_future.result(),
        chc_financial_future.result(),
        pcn_financial_future.result(),
        nppcc_financial_future.result(),
        fiscal_year_future.result(),
        upcc_pcps_future.result(),
        chc_pcps_future.result(),
        practitioner_role_future.result(),
        status_tracker_future.result()
    ))
    
    # Second extraction phase
    extract_2 = start_pcd_extract_2.submit()
    
    # Parallel API calls for second phase
    provincial_risk_future = provincial_risk_tracking.submit(wait_for=[extract_2])
    decision_log_future = decision_log.submit(wait_for=[extract_2])
    ha_hierarchy_future = ha_hierarchy.submit(wait_for=[extract_2])
    hr_records_future = hr_records.submit(wait_for=[extract_2])
    uppc_budget_future = uppc_budget.submit(wait_for=[extract_2])
    chc_budget_future = chc_budget.submit(wait_for=[extract_2])
    pcn_budget_future = pcn_budget.submit(wait_for=[extract_2])
    nppcc_budget_future = nppcc_budget.submit(wait_for=[extract_2])
    
    # Wait for all second phase tasks to complete
    phase2_results = asyncio.run(asyncio.gather(
        provincial_risk_future.result(),
        decision_log_future.result(),
        ha_hierarchy_future.result(),
        hr_records_future.result(),
        uppc_budget_future.result(),
        chc_budget_future.result(),
        pcn_budget_future.result(),
        nppcc_budget_future.result()
    ))
    
    # File upload
    file_upload_result = pcd_file_upload.submit()
    
    # Final notification
    success = all([
        all(phase1_results),
        all(phase2_results),
        file_upload_result.result()
    ])
    
    notification_result = etl_notification.submit(success)
    
    return notification_result.result()

if __name__ == "__main__":
    # Deployment scheduling would be configured via Prefect UI/API
    # Start date: 2021-01-01T00:00:00Z, catchup: False
    pcd_etl_flow()