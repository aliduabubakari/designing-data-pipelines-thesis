import os
import requests
from typing import Dict, Any
from prefect import flow, task


@task
def check_pcd_sftp_folder(job_template_file: str) -> Dict[str, Any]:
    """Check PCD SFTP folder for data availability using Kubernetes job."""
    # In a real implementation, this would use kubernetes client to run the job
    # For now, simulating the container run
    print(f"Running Kubernetes job from template: {job_template_file}")
    return {"status": "completed", "source": "sftp_check"}


@task
def check_pcd_shared_folder(job_template_file: str) -> Dict[str, Any]:
    """Check PCD shared folder for data availability using Kubernetes job."""
    # In a real implementation, this would use kubernetes client to run the job
    print(f"Running Kubernetes job from template: {job_template_file}")
    return {"status": "completed", "source": "shared_folder_check"}


@task
def start_pcd_extract_1() -> Dict[str, Any]:
    """Start first phase of PCD data extraction."""
    print("Starting PCD Extract Phase 1")
    return {"phase": 1, "status": "started"}


@task
def start_pcd_extract_2() -> Dict[str, Any]:
    """Start second phase of PCD data extraction."""
    print("Starting PCD Extract Phase 2")
    return {"phase": 2, "status": "started"}


@task
def extract_financial_expense(endpoint: str) -> Dict[str, Any]:
    """Extract financial expense data from PCD API."""
    response = requests.get(endpoint)
    response.raise_for_status()
    return {"data": response.json(), "source": "financial_expense"}


@task
def extract_upcc_financial_reporting(endpoint: str) -> Dict[str, Any]:
    """Extract UPCC financial reporting data from PCD API."""
    response = requests.get(endpoint)
    response.raise_for_status()
    return {"data": response.json(), "source": "upcc_financial_reporting"}


@task
def extract_chc_financial_reporting(endpoint: str) -> Dict[str, Any]:
    """Extract CHC financial reporting data from PCD API."""
    response = requests.get(endpoint)
    response.raise_for_status()
    return {"data": response.json(), "source": "chc_financial_reporting"}


@task
def extract_pcn_financial_reporting(endpoint: str) -> Dict[str, Any]:
    """Extract PCN financial reporting data from PCD API."""
    response = requests.get(endpoint)
    response.raise_for_status()
    return {"data": response.json(), "source": "pcn_financial_reporting"}


@task
def extract_nppcc_financial_reporting(endpoint: str) -> Dict[str, Any]:
    """Extract NPPCC financial reporting data from PCD API."""
    response = requests.get(endpoint)
    response.raise_for_status()
    return {"data": response.json(), "source": "nppcc_financial_reporting"}


@task
def extract_fiscal_year_reporting_dates(endpoint: str) -> Dict[str, Any]:
    """Extract fiscal year reporting dates from PCD API."""
    response = requests.get(endpoint)
    response.raise_for_status()
    return {"data": response.json(), "source": "fiscal_year_reporting_dates"}


@task
def extract_upcc_primary_care_patient_services(endpoint: str) -> Dict[str, Any]:
    """Extract UPCC primary care patient services data from PCD API."""
    response = requests.get(endpoint)
    response.raise_for_status()
    return {"data": response.json(), "source": "upcc_pcps"}


@task
def extract_chc_primary_care_patient_services(endpoint: str) -> Dict[str, Any]:
    """Extract CHC primary care patient services data from PCD API."""
    response = requests.get(endpoint)
    response.raise_for_status()
    return {"data": response.json(), "source": "chc_pcps"}


@task
def extract_practitioner_role_mapping(endpoint: str) -> Dict[str, Any]:
    """Extract practitioner role mapping data from PCD API."""
    response = requests.get(endpoint)
    response.raise_for_status()
    return {"data": response.json(), "source": "practitioner_role_mapping"}


@task
def extract_status_tracker(endpoint: str) -> Dict[str, Any]:
    """Extract status tracker data from PCD API."""
    response = requests.get(endpoint)
    response.raise_for_status()
    return {"data": response.json(), "source": "status_tracker"}


@task
def extract_hr_records(endpoint: str) -> Dict[str, Any]:
    """Extract HR records data from PCD API."""
    response = requests.get(endpoint)
    response.raise_for_status()
    return {"data": response.json(), "source": "hr_records"}


@task
def extract_provincial_risk_tracking(endpoint: str) -> Dict[str, Any]:
    """Extract provincial risk tracking data from PCD API."""
    response = requests.get(endpoint)
    response.raise_for_status()
    return {"data": response.json(), "source": "provincial_risk_tracking"}


@task
def extract_decision_log(endpoint: str) -> Dict[str, Any]:
    """Extract decision log data from PCD API."""
    response = requests.get(endpoint)
    response.raise_for_status()
    return {"data": response.json(), "source": "decision_log"}


@task
def extract_ha_hierarchy(endpoint: str) -> Dict[str, Any]:
    """Extract health authority hierarchy data from PCD API."""
    response = requests.get(endpoint)
    response.raise_for_status()
    return {"data": response.json(), "source": "ha_hierarchy"}


@task
def extract_uppc_budget(endpoint: str) -> Dict[str, Any]:
    """Extract UPCC budget data from PCD API."""
    response = requests.get(endpoint)
    response.raise_for_status()
    return {"data": response.json(), "source": "uppc_budget"}


@task
def extract_chc_budget(endpoint: str) -> Dict[str, Any]:
    """Extract CHC budget data from PCD API."""
    response = requests.get(endpoint)
    response.raise_for_status()
    return {"data": response.json(), "source": "chc_budget"}


@task
def extract_pcn_budget(endpoint: str) -> Dict[str, Any]:
    """Extract PCN budget data from PCD API."""
    response = requests.get(endpoint)
    response.raise_for_status()
    return {"data": response.json(), "source": "pcn_budget"}


@task
def extract_nppcc_budget(endpoint: str) -> Dict[str, Any]:
    """Extract NPPCC budget data from PCD API."""
    response = requests.get(endpoint)
    response.raise_for_status()
    return {"data": response.json(), "source": "nppcc_budget"}


@task
def pcd_file_upload(job_template_file: str) -> Dict[str, Any]:
    """Upload and process PCD files using Kubernetes job."""
    # In a real implementation, this would use kubernetes client to run the job
    print(f"Running PCD file upload job from template: {job_template_file}")
    return {"status": "completed", "source": "file_upload"}


@task
def send_etl_notification(results: Dict[str, Any]) -> Dict[str, Any]:
    """Send email notification based on pipeline execution results."""
    # In a real implementation, this would send an email
    print(f"Sending ETL notification with results: {results}")
    return {"status": "notification_sent", "results": results}


@flow(name="pcd-etl")
def pcd_etl_flow():
    """ETL pipeline for PCD data with multiple HTTP API calls and Kubernetes job."""
    
    # Environment variables or default values for endpoints and job templates
    sftp_job_template = os.getenv("PCD_EMPTYSFTP_JOB", "pcd-sftp-check-job.yaml")
    shared_dir_job_template = os.getenv("PCD_EMPTYDIR_JOB", "pcd-shared-dir-check-job.yaml")
    pcd_job_template = os.getenv("PCD_JOB", "pcd-processing-job.yaml")
    
    # API endpoints (using environment variables or defaults)
    endpoints = {
        "financial_expense": os.getenv("PCD_FINANCIAL_EXPENSE_URL", "https://api.pcd.gov.bc.ca/financial-expense"),
        "upcc_financial_reporting": os.getenv("PCD_UPCC_FINANCIAL_REPORTING_URL", "https://api.pcd.gov.bc.ca/upcc-financial"),
        "chc_financial_reporting": os.getenv("PCD_CHC_FINANCIAL_REPORTING_URL", "https://api.pcd.gov.bc.ca/chc-financial"),
        "pcn_financial_reporting": os.getenv("PCD_PCN_FINANCIAL_REPORTING_URL", "https://api.pcd.gov.bc.ca/pcn-financial"),
        "nppcc_financial_reporting": os.getenv("PCD_NPPCC_FINANCIAL_REPORTING_URL", "https://api.pcd.gov.bc.ca/nppcc-financial"),
        "fiscal_year_reporting_dates": os.getenv("PCD_FISCAL_YEAR_REPORTING_DATES_URL", "https://api.pcd.gov.bc.ca/fiscal-dates"),
        "upcc_pcps": os.getenv("PCD_UPCC_PCPS_URL", "https://api.pcd.gov.bc.ca/upcc-pcps"),
        "chc_pcps": os.getenv("PCD_CHC_PCPS_URL", "https://api.pcd.gov.bc.ca/chc-pcps"),
        "practitioner_role_mapping": os.getenv("PCD_PRACTITIONER_ROLE_MAPPING_URL", "https://api.pcd.gov.bc.ca/practitioner-roles"),
        "status_tracker": os.getenv("PCD_STATUS_TRACKER_URL", "https://api.pcd.gov.bc.ca/status-tracker"),
        "hr_records": os.getenv("PCD_HR_RECORDS_URL", "https://api.pcd.gov.bc.ca/hr-records"),
        "provincial_risk_tracking": os.getenv("PCD_PROVINCIAL_RISK_TRACKING_URL", "https://api.pcd.gov.bc.ca/risk-tracking"),
        "decision_log": os.getenv("PCD_DECISION_LOG_URL", "https://api.pcd.gov.bc.ca/decision-log"),
        "ha_hierarchy": os.getenv("PCD_HA_HIERARCHY_URL", "https://api.pcd.gov.bc.ca/ha-hierarchy"),
        "uppc_budget": os.getenv("PCD_UPCC_BUDGET_URL", "https://api.pcd.gov.bc.ca/uppc-budget"),
        "chc_budget": os.getenv("PCD_CHC_BUDGET_URL", "https://api.pcd.gov.bc.ca/chc-budget"),
        "pcn_budget": os.getenv("PCD_PCN_BUDGET_URL", "https://api.pcd.gov.bc.ca/pcn-budget"),
        "nppcc_budget": os.getenv("PCD_NPPCC_BUDGET_URL", "https://api.pcd.gov.bc.ca/nppcc-budget")
    }
    
    # Step 1: Check PCD SFTP folder
    sftp_check = check_pcd_sftp_folder.submit(sftp_job_template)
    
    # Step 2: Check PCD shared folder (depends on SFTP check)
    shared_folder_check = check_pcd_shared_folder.submit(shared_dir_job_template, wait_for=[sftp_check])
    
    # Step 3: Start PCD Extract 1 (depends on shared folder check)
    extract_1 = start_pcd_extract_1.submit(wait_for=[shared_folder_check])
    
    # Phase 1: Parallel HTTP requests (all depend on extract_1)
    phase1_tasks = [
        extract_status_tracker.submit(endpoints["status_tracker"], wait_for=[extract_1]),
        extract_financial_expense.submit(endpoints["financial_expense"], wait_for=[extract_1]),
        extract_upcc_financial_reporting.submit(endpoints["upcc_financial_reporting"], wait_for=[extract_1]),
        extract_chc_financial_reporting.submit(endpoints["chc_financial_reporting"], wait_for=[extract_1]),
        extract_pcn_financial_reporting.submit(endpoints["pcn_financial_reporting"], wait_for=[extract_1]),
        extract_nppcc_financial_reporting.submit(endpoints["nppcc_financial_reporting"], wait_for=[extract_1]),
        extract_fiscal_year_reporting_dates.submit(endpoints["fiscal_year_reporting_dates"], wait_for=[extract_1]),
        extract_upcc_primary_care_patient_services.submit(endpoints["upcc_pcps"], wait_for=[extract_1]),
        extract_chc_primary_care_patient_services.submit(endpoints["chc_pcps"], wait_for=[extract_1]),
        extract_practitioner_role_mapping.submit(endpoints["practitioner_role_mapping"], wait_for=[extract_1])
    ]
    
    # Step 4: Start PCD Extract 2 (waits for all phase 1 tasks)
    extract_2 = start_pcd_extract_2.submit(wait_for=phase1_tasks)
    
    # Phase 2: Parallel HTTP requests (all depend on extract_2)
    phase2_tasks = [
        extract_provincial_risk_tracking.submit(endpoints["provincial_risk_tracking"], wait_for=[extract_2]),
        extract_decision_log.submit(endpoints["decision_log"], wait_for=[extract_2]),
        extract_ha_hierarchy.submit(endpoints["ha_hierarchy"], wait_for=[extract_2]),
        extract_hr_records.submit(endpoints["hr_records"], wait_for=[extract_2]),
        extract_uppc_budget.submit(endpoints["uppc_budget"], wait_for=[extract_2]),
        extract_chc_budget.submit(endpoints["chc_budget"], wait_for=[extract_2]),
        extract_pcn_budget.submit(endpoints["pcn_budget"], wait_for=[extract_2]),
        extract_nppcc_budget.submit(endpoints["nppcc_budget"], wait_for=[extract_2])
    ]
    
    # Step 5: PCD file upload (waits for all phase 2 tasks)
    file_upload = pcd_file_upload.submit(pcd_job_template, wait_for=phase2_tasks)
    
    # Step 6: Send notification (waits for file upload)
    notification = send_etl_notification.submit({"status": "success"}, wait_for=[file_upload])
    
    return notification


if __name__ == "__main__":
    # For deployment scheduling, configure this flow with a schedule in Prefect
    pcd_etl_flow()