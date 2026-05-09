from prefect import flow, task
from prefect.tasks import kubernetes
from prefect.blocks.notifications import EmailNotificationBlock
import requests
from typing import List, Any
import asyncio
from prefect import get_run_logger

@task
def check_pcd_sftp_folder():
    logger = get_run_logger()
    logger.info("Checking PCD SFTP folder for data availability")
    # Placeholder for Kubernetes job execution
    # job_template_file should be configured in Prefect block or variable
    job_result = kubernetes.run_namespaced_job(
        body={"apiVersion": "batch/v1", "kind": "Job", "metadata": {"name": "pcd-sftp-check"}},
        namespace="default"
    )
    return job_result

@task
def check_pcd_shared_folder():
    logger = get_run_logger()
    logger.info("Checking PCD shared folder for data availability")
    # Placeholder for Kubernetes job execution
    job_result = kubernetes.run_namespaced_job(
        body={"apiVersion": "batch/v1", "kind": "Job", "metadata": {"name": "pcd-shared-check"}},
        namespace="default"
    )
    return job_result

@task
def start_pcd_extract_1():
    logger = get_run_logger()
    logger.info("Starting first phase of PCD data extraction")
    # Mechanism unknown - assuming simple pass-through
    return True

@task
def start_pcd_extract_2():
    logger = get_run_logger()
    logger.info("Starting second phase of PCD data extraction")
    # Mechanism unknown - assuming simple pass-through
    return True

@task
def financial_expense():
    logger = get_run_logger()
    logger.info("Extracting financial expense data from PCD API")
    response = requests.get("{{var.value.pcd_financial_expense_url}}")
    response.raise_for_status()
    return response.json()

@task
def upcc_financial_reporting():
    logger = get_run_logger()
    logger.info("Extracting UPCC financial reporting data from PCD API")
    response = requests.get("{{var.value.pcd_upcc_financial_reporting_url}}")
    response.raise_for_status()
    return response.json()

@task
def chc_financial_reporting():
    logger = get_run_logger()
    logger.info("Extracting CHC financial reporting data from PCD API")
    response = requests.get("{{var.value.pcd_chc_financial_reporting_url}}")
    response.raise_for_status()
    return response.json()

@task
def pcn_financial_reporting():
    logger = get_run_logger()
    logger.info("Extracting PCN financial reporting data from PCD API")
    response = requests.get("{{var.value.pcd_pcn_financial_reporting_url}}")
    response.raise_for_status()
    return response.json()

@task
def nppcc_financial_reporting():
    logger = get_run_logger()
    logger.info("Extracting NPPCC financial reporting data from PCD API")
    response = requests.get("{{var.value.pcd_nppcc_financial_reporting_url}}")
    response.raise_for_status()
    return response.json()

@task
def fiscal_year_reporting_dates():
    logger = get_run_logger()
    logger.info("Extracting fiscal year reporting dates from PCD API")
    response = requests.get("{{var.value.pcd_fiscal_year_reporting_dates_url}}")
    response.raise_for_status()
    return response.json()

@task
def upcc_primary_care_patient_services():
    logger = get_run_logger()
    logger.info("Extracting UPCC primary care patient services data from PCD API")
    response = requests.get("{{var.value.pcd_upcc_pcps_url}}")
    response.raise_for_status()
    return response.json()

@task
def chc_primary_care_patient_services():
    logger = get_run_logger()
    logger.info("Extracting CHC primary care patient services data from PCD API")
    response = requests.get("{{var.value.pcd_chc_pcps_url}}")
    response.raise_for_status()
    return response.json()

@task
def practitioner_role_mapping():
    logger = get_run_logger()
    logger.info("Extracting practitioner role mapping data from PCD API")
    response = requests.get("{{var.value.pcd_practitioner_role_mapping_url}}")
    response.raise_for_status()
    return response.json()

@task
def status_tracker():
    logger = get_run_logger()
    logger.info("Extracting status tracker data from PCD API")
    response = requests.get("{{var.value.pcd_status_tracker_url}}")
    response.raise_for_status()
    return response.json()

@task
def hr_records():
    logger = get_run_logger()
    logger.info("Extracting HR records data from PCD API")
    response = requests.get("{{var.value.pcd_hr_records_url}}")
    response.raise_for_status()
    return response.json()

@task
def provincial_risk_tracking():
    logger = get_run_logger()
    logger.info("Extracting provincial risk tracking data from PCD API")
    response = requests.get("{{var.value.pcd_provincial_risk_tracking_url}}")
    response.raise_for_status()
    return response.json()

@task
def decision_log():
    logger = get_run_logger()
    logger.info("Extracting decision log data from PCD API")
    response = requests.get("{{var.value.pcd_decision_log_url}}")
    response.raise_for_status()
    return response.json()

@task
def ha_hierarchy():
    logger = get_run_logger()
    logger.info("Extracting health authority hierarchy data from PCD API")
    response = requests.get("{{var.value.pcd_ha_hierarchy_url}}")
    response.raise_for_status()
    return response.json()

@task
def upcc_budget():
    logger = get_run_logger()
    logger.info("Extracting UPCC budget data from PCD API")
    response = requests.get("{{var.value.pcd_upcc_budget_url}}")
    response.raise_for_status()
    return response.json()

@task
def chc_budget():
    logger = get_run_logger()
    logger.info("Extracting CHC budget data from PCD API")
    response = requests.get("{{var.value.pcd_chc_budget_url}}")
    response.raise_for_status()
    return response.json()

@task
def pcn_budget():
    logger = get_run_logger()
    logger.info("Extracting PCN budget data from PCD API")
    response = requests.get("{{var.value.pcd_pcn_budget_url}}")
    response.raise_for_status()
    return response.json()

@task
def nppcc_budget():
    logger = get_run_logger()
    logger.info("Extracting NPPCC budget data from PCD API")
    response = requests.get("{{var.value.pcd_nppcc_budget_url}}")
    response.raise_for_status()
    return response.json()

@task
def pcd_file_upload():
    logger = get_run_logger()
    logger.info("Uploading and processing PCD files using Kubernetes job")
    job_result = kubernetes.run_namespaced_job(
        body={"apiVersion": "batch/v1", "kind": "Job", "metadata": {"name": "pcd-file-upload"}},
        namespace="default"
    )
    return job_result

@task
def etl_notification(success: bool):
    logger = get_run_logger()
    subject = "PCD ETL Pipeline Completed Successfully" if success else "PCD ETL Pipeline Failed"
    body = "The PCD ETL pipeline has completed execution."
    
    try:
        email_block = EmailNotificationBlock.load("pcd-etl-email")
        email_block.notify(subject=subject, body=body)
    except:
        logger.warning("Email notification block not configured, skipping email send")
    
    logger.info(f"ETL notification sent: {subject}")

@flow(name="pcd-etl")
def pcd_etl_flow():
    # Initial folder checks
    sftp_result = check_pcd_sftp_folder()
    shared_result = check_pcd_shared_folder(sftp_result)
    
    # First extraction phase
    extract_1_result = start_pcd_extract_1(shared_result)
    
    # Parallel API calls for first phase
    status_tracker_future = status_tracker.submit(extract_1_result)
    financial_expense_future = financial_expense.submit(extract_1_result)
    upcc_financial_future = upcc_financial_reporting.submit(extract_1_result)
    chc_financial_future = chc_financial_reporting.submit(extract_1_result)
    pcn_financial_future = pcn_financial_reporting.submit(extract_1_result)
    nppcc_financial_future = nppcc_financial_reporting.submit(extract_1_result)
    fiscal_year_future = fiscal_year_reporting_dates.submit(extract_1_result)
    upcc_pcps_future = upcc_primary_care_patient_services.submit(extract_1_result)
    chc_pcps_future = chc_primary_care_patient_services.submit(extract_1_result)
    practitioner_role_future = practitioner_role_mapping.submit(extract_1_result)
    
    # Wait for all first phase tasks to complete
    phase1_results = asyncio.gather(
        status_tracker_future,
        financial_expense_future,
        upcc_financial_future,
        chc_financial_future,
        pcn_financial_future,
        nppcc_financial_future,
        fiscal_year_future,
        upcc_pcps_future,
        chc_pcps_future,
        practitioner_role_future
    )
    
    # Second extraction phase
    extract_2_result = start_pcd_extract_2(phase1_results)
    
    # Parallel API calls for second phase
    provincial_risk_future = provincial_risk_tracking.submit(extract_2_result)
    decision_log_future = decision_log.submit(extract_2_result)
    ha_hierarchy_future = ha_hierarchy.submit(extract_2_result)
    hr_records_future = hr_records.submit(extract_2_result)
    upcc_budget_future = upcc_budget.submit(extract_2_result)
    chc_budget_future = chc_budget.submit(extract_2_result)
    pcn_budget_future = pcn_budget.submit(extract_2_result)
    nppcc_budget_future = nppcc_budget.submit(extract_2_result)
    
    # Wait for all second phase tasks to complete
    phase2_results = asyncio.gather(
        provincial_risk_future,
        decision_log_future,
        ha_hierarchy_future,
        hr_records_future,
        upcc_budget_future,
        chc_budget_future,
        pcn_budget_future,
        nppcc_budget_future
    )
    
    # File upload
    upload_result = pcd_file_upload(phase2_results)
    
    # Final notification
    etl_notification(upload_result)
    
    return upload_result

if __name__ == "__main__":
    # Schedule deployment would be configured separately
    # Example: flow.serve(name="pcd-etl", cron="0 0 * * *")
    pcd_etl_flow()