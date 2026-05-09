import os
import requests
import subprocess
from typing import Dict, Any
from prefect import flow, task


@task
def check_pcd_sftp_folder(job_template_file: str) -> Dict[str, Any]:
    """Check PCD SFTP folder for data availability using Kubernetes job."""
    # Using shell command to run kubectl for Kubernetes job
    cmd = f"kubectl apply -f {job_template_file}"
    result = subprocess.run(cmd, shell=True, capture_output=True, text=True)
    if result.returncode != 0:
        raise Exception(f"Failed to run SFTP check job: {result.stderr}")
    return {"status": "completed", "output": result.stdout}


@task
def check_pcd_shared_folder(job_template_file: str) -> Dict[str, Any]:
    """Check PCD shared folder for data availability using Kubernetes job."""
    cmd = f"kubectl apply -f {job_template_file}"
    result = subprocess.run(cmd, shell=True, capture_output=True, text=True)
    if result.returncode != 0:
        raise Exception(f"Failed to run shared folder check job: {result.stderr}")
    return {"status": "completed", "output": result.stdout}


@task
def start_pcd_extract_1() -> Dict[str, Any]:
    """Start first phase of PCD data extraction."""
    # Using shell command as default for unknown mechanism
    cmd = "echo 'Starting PCD Extract Phase 1'"
    result = subprocess.run(cmd, shell=True, capture_output=True, text=True)
    return {"status": "started", "phase": 1}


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
def start_pcd_extract_2() -> Dict[str, Any]:
    """Start second phase of PCD data extraction."""
    cmd = "echo 'Starting PCD Extract Phase 2'"
    result = subprocess.run(cmd, shell=True, capture_output=True, text=True)
    return {"status": "started", "phase": 2}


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
def extract_hr_records(endpoint: str) -> Dict[str, Any]:
    """Extract HR records data from PCD API."""
    response = requests.get(endpoint)
    response.raise_for_status()
    return {"data": response.json(), "source": "hr_records"}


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
    cmd = f"kubectl apply -f {job_template_file}"
    result = subprocess.run(cmd, shell=True, capture_output=True, text=True)
    if result.returncode != 0:
        raise Exception(f"Failed to run PCD file upload job: {result.stderr}")
    return {"status": "completed", "output": result.stdout}


@task
def etl_notification(results: Dict[str, Any]) -> Dict[str, Any]:
    """Send email notification based on pipeline execution results."""
    # Simulate email notification
    print(f"ETL Pipeline completed. Results: {results}")
    return {"status": "notification_sent", "results": results}


@flow(name="pcd-etl")
def pcd_etl_flow():
    """ETL pipeline for PCD data with multiple HTTP API calls and Kubernetes job."""
    # Environment variables or default values for endpoints and job templates
    endpoints = {
        "pcd_financial_expense_url": os.getenv("PCD_FINANCIAL_EXPENSE_URL", "http://api.example.com/financial-expense"),
        "pcd_upcc_financial_reporting_url": os.getenv("PCD_UPCC_FINANCIAL_REPORTING_URL", "http://api.example.com/upcc-financial"),
        "pcd_chc_financial_reporting_url": os.getenv("PCD_CHC_FINANCIAL_REPORTING_URL", "http://api.example.com/chc-financial"),
        "pcd_pcn_financial_reporting_url": os.getenv("PCD_PCN_FINANCIAL_REPORTING_URL", "http://api.example.com/pcn-financial"),
        "pcd_nppcc_financial_reporting_url": os.getenv("PCD_NPPCC_FINANCIAL_REPORTING_URL", "http://api.example.com/nppcc-financial"),
        "pcd_fiscal_year_reporting_dates_url": os.getenv("PCD_FISCAL_YEAR_URL", "http://api.example.com/fiscal-year"),
        "pcd_upcc_pcps_url": os.getenv("PCD_UPCC_PCPS_URL", "http://api.example.com/upcc-pcps"),
        "pcd_chc_pcps_url": os.getenv("PCD_CHC_PCPS_URL", "http://api.example.com/chc-pcps"),
        "pcd_practitioner_role_mapping_url": os.getenv("PCD_PRACTITIONER_URL", "http://api.example.com/practitioner"),
        "pcd_status_tracker_url": os.getenv("PCD_STATUS_TRACKER_URL", "http://api.example.com/status-tracker"),
        "pcd_provincial_risk_tracking_url": os.getenv("PCD_PROVINCIAL_RISK_URL", "http://api.example.com/provincial-risk"),
        "pcd_decision_log_url": os.getenv("PCD_DECISION_LOG_URL", "http://api.example.com/decision-log"),
        "pcd_ha_hierarchy_url": os.getenv("PCD_HA_HIERARCHY_URL", "http://api.example.com/ha-hierarchy"),
        "pcd_hr_records_url": os.getenv("PCD_HR_RECORDS_URL", "http://api.example.com/hr-records"),
        "pcd_upcc_budget_url": os.getenv("PCD_UPCC_BUDGET_URL", "http://api.example.com/upcc-budget"),
        "pcd_chc_budget_url": os.getenv("PCD_CHC_BUDGET_URL", "http://api.example.com/chc-budget"),
        "pcd_pcn_budget_url": os.getenv("PCD_PCN_BUDGET_URL", "http://api.example.com/pcn-budget"),
        "pcd_nppcc_budget_url": os.getenv("PCD_NPPCC_BUDGET_URL", "http://api.example.com/nppcc-budget"),
    }
    
    job_templates = {
        "pcd_emtysftp_job": os.getenv("PCD_EMPTY_SFTP_JOB", "pcd-empty-sftp-job.yaml"),
        "pcd_emtydir_job": os.getenv("PCD_EMPTY_DIR_JOB", "pcd-empty-dir-job.yaml"),
        "pcd_job": os.getenv("PCD_JOB", "pcd-job.yaml"),
    }
    
    # Step 1: Check PCD SFTP Folder
    sftp_check = check_pcd_sftp_folder.submit(job_templates["pcd_emtysftp_job"])
    
    # Step 2: Check PCD Shared Folder (depends on SFTP check)
    shared_folder_check = check_pcd_shared_folder.submit(
        job_templates["pcd_emtydir_job"],
        wait_for=[sftp_check]
    )
    
    # Step 3: Start PCD Extract 1 (depends on shared folder check)
    extract_1_start = start_pcd_extract_1.submit(wait_for=[shared_folder_check])
    
    # Step 4: Fan out - Parallel HTTP requests for phase 1 data
    phase_1_tasks = [
        extract_status_tracker.submit(endpoints["pcd_status_tracker_url"]),
        extract_financial_expense.submit(endpoints["pcd_financial_expense_url"]),
        extract_upcc_financial_reporting.submit(endpoints["pcd_upcc_financial_reporting_url"]),
        extract_chc_financial_reporting.submit(endpoints["pcd_chc_financial_reporting_url"]),
        extract_pcn_financial_reporting.submit(endpoints["pcd_pcn_financial_reporting_url"]),
        extract_nppcc_financial_reporting.submit(endpoints["pcd_nppcc_financial_reporting_url"]),
        extract_fiscal_year_reporting_dates.submit(endpoints["pcd_fiscal_year_reporting_dates_url"]),
        extract_upcc_primary_care_patient_services.submit(endpoints["pcd_upcc_pcps_url"]),
        extract_chc_primary_care_patient_services.submit(endpoints["pcd_chc_pcps_url"]),
        extract_practitioner_role_mapping.submit(endpoints["pcd_practitioner_role_mapping_url"]),
    ]
    
    # Wait for all phase 1 tasks to complete
    for task in phase_1_tasks:
        task.wait()
    
    # Step 5: Start PCD Extract 2 (depends on all phase 1 tasks)
    extract_2_start = start_pcd_extract_2.submit(wait_for=phase_1_tasks)
    
    # Step 6: Fan out - Parallel HTTP requests for phase 2 data
    phase_2_tasks = [
        extract_provincial_risk_tracking.submit(endpoints["pcd_provincial_risk_tracking_url"]),
        extract_decision_log.submit(endpoints["pcd_decision_log_url"]),
        extract_ha_hierarchy.submit(endpoints["pcd_ha_hierarchy_url"]),
        extract_hr_records.submit(endpoints["pcd_hr_records_url"]),
        extract_uppc_budget.submit(endpoints["pcd_upcc_budget_url"]),
        extract_chc_budget.submit(endpoints["pcd_chc_budget_url"]),
        extract_pcn_budget.submit(endpoints["pcd_pcn_budget_url"]),
        extract_nppcc_budget.submit(endpoints["pcd_nppcc_budget_url"]),
    ]
    
    # Wait for all phase 2 tasks to complete
    for task in phase_2_tasks:
        task.wait()
    
    # Step 7: PCD File Upload (depends on all phase 2 tasks)
    file_upload = pcd_file_upload.submit(
        job_templates["pcd_job"],
        wait_for=phase_2_tasks
    )
    
    # Step 8: Send notification (depends on file upload)
    notification = etl_notification.submit(
        {"status": "success", "job_id": "pcd-etl"},
        wait_for=[file_upload]
    )
    
    return notification


if __name__ == "__main__":
    # For deployment scheduling, configure a schedule in Prefect deployment
    pcd_etl_flow()