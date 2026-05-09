import json
import os
import subprocess
import time
from typing import List

import requests
from dagster import job, op, Nothing


@op
def check_pcd_sftp_folder() -> str:
    """Check PCD SFTP folder for data availability using Kubernetes job."""
    job_template_file = os.getenv("pcd_emtysftp_job", "pcd_emtysftp_job.yaml")
    # Minimal stub: simulate running a Kubernetes job
    result = subprocess.run(
        ["kubectl", "apply", "-f", job_template_file], capture_output=True, text=True
    )
    if result.returncode != 0:
        raise Exception(f"Kubernetes job failed: {result.stderr}")
    return "SFTP folder checked"


@op
def check_pcd_shared_folder(check_pcd_sftp_folder: str) -> str:
    """Check PCD shared folder for data availability using Kubernetes job."""
    job_template_file = os.getenv("pcd_emtydir_job", "pcd_emtydir_job.yaml")
    # Minimal stub: simulate running a Kubernetes job
    result = subprocess.run(
        ["kubectl", "apply", "-f", job_template_file], capture_output=True, text=True
    )
    if result.returncode != 0:
        raise Exception(f"Kubernetes job failed: {result.stderr}")
    return "Shared folder checked"


@op
def start_pcd_extract_1(check_pcd_shared_folder: str) -> str:
    """Start first phase of PCD data extraction."""
    # Mechanism unknown: assume minimal implementation
    return "Extract phase 1 started"


@op
def financial_expense(start_pcd_extract_1: str) -> str:
    """Extract financial expense data from PCD API."""
    endpoint = os.getenv("pcd_financial_expense_url", "http://example.com/financial_expense")
    response = requests.get(endpoint)
    response.raise_for_status()
    return f"Financial expense data extracted: {response.text[:100]}"


@op
def upcc_financial_reportingr(start_pcd_extract_1: str) -> str:
    """Extract UPCC financial reporting data from PCD API."""
    endpoint = os.getenv("pcd_upcc_financial_reporting_url", "http://example.com/upcc_financial")
    response = requests.get(endpoint)
    response.raise_for_status()
    return f"UPCC financial reporting data extracted: {response.text[:100]}"


@op
def chc_financial_reporting(start_pcd_extract_1: str) -> str:
    """Extract CHC financial reporting data from PCD API."""
    endpoint = os.getenv("pcd_chc_financial_reporting_url", "http://example.com/chc_financial")
    response = requests.get(endpoint)
    response.raise_for_status()
    return f"CHC financial reporting data extracted: {response.text[:100]}"


@op
def pcn_financial_reporting(start_pcd_extract_1: str) -> str:
    """Extract PCN financial reporting data from PCD API."""
    endpoint = os.getenv("pcd_pcn_financial_reporting_url", "http://example.com/pcn_financial")
    response = requests.get(endpoint)
    response.raise_for_status()
    return f"PCN financial reporting data extracted: {response.text[:100]}"


@op
def nppcc_financial_reporting(start_pcd_extract_1: str) -> str:
    """Extract NPPCC financial reporting data from PCD API."""
    endpoint = os.getenv("pcd_nppcc_financial_reporting_url", "http://example.com/nppcc_financial")
    response = requests.get(endpoint)
    response.raise_for_status()
    return f"NPPCC financial reporting data extracted: {response.text[:100]}"


@op
def fiscal_year_reporting_dates(start_pcd_extract_1: str) -> str:
    """Extract fiscal year reporting dates from PCD API."""
    endpoint = os.getenv("pcd_fiscal_year_reporting_dates_url", "http://example.com/fiscal_dates")
    response = requests.get(endpoint)
    response.raise_for_status()
    return f"Fiscal year reporting dates extracted: {response.text[:100]}"


@op
def upcc_primary_care_patient_services(start_pcd_extract_1: str) -> str:
    """Extract UPCC primary care patient services data from PCD API."""
    endpoint = os.getenv("pcd_upcc_pcps_url", "http://example.com/upcc_pcps")
    response = requests.get(endpoint)
    response.raise_for_status()
    return f"UPCC PCPS data extracted: {response.text[:100]}"


@op
def chc_primary_care_patient_services(start_pcd_extract_1: str) -> str:
    """Extract CHC primary care patient services data from PCD API."""
    endpoint = os.getenv("pcd_chc_pcps_url", "http://example.com/chc_pcps")
    response = requests.get(endpoint)
    response.raise_for_status()
    return f"CHC PCPS data extracted: {response.text[:100]}"


@op
def practitioner_role_mapping(start_pcd_extract_1: str) -> str:
    """Extract practitioner role mapping data from PCD API."""
    endpoint = os.getenv("pcd_practitioner_role_mapping_url", "http://example.com/practitioner_mapping")
    response = requests.get(endpoint)
    response.raise_for_status()
    return f"Practitioner role mapping data extracted: {response.text[:100]}"


@op
def status_tracker(start_pcd_extract_1: str) -> str:
    """Extract status tracker data from PCD API."""
    endpoint = os.getenv("pcd_status_tracker_url", "http://example.com/status_tracker")
    response = requests.get(endpoint)
    response.raise_for_status()
    return f"Status tracker data extracted: {response.text[:100]}"


@op
def start_pcd_extract_2(
    status_tracker: str,
    financial_expense: str,
    upcc_financial_reportingr: str,
    chc_financial_reporting: str,
    pcn_financial_reporting: str,
    nppcc_financial_reporting: str,
    fiscal_year_reporting_dates: str,
    upcc_primary_care_patient_services: str,
    chc_primary_care_patient_services: str,
    practitioner_role_mapping: str,
) -> str:
    """Start second phase of PCD data extraction."""
    # Mechanism unknown: assume minimal implementation
    return "Extract phase 2 started"


@op
def hr_records(start_pcd_extract_2: str) -> str:
    """Extract HR records data from PCD API."""
    endpoint = os.getenv("pcd_hr_records_url", "http://example.com/hr_records")
    response = requests.get(endpoint)
    response.raise_for_status()
    return f"HR records data extracted: {response.text[:100]}"


@op
def provincial_risk_tracking(start_pcd_extract_2: str) -> str:
    """Extract provincial risk tracking data from PCD API."""
    endpoint = os.getenv("pcd_provincial_risk_tracking_url", "http://example.com/provincial_risk")
    response = requests.get(endpoint)
    response.raise_for_status()
    return f"Provincial risk tracking data extracted: {response.text[:100]}"


@op
def decision_log(start_pcd_extract_2: str) -> str:
    """Extract decision log data from PCD API."""
    endpoint = os.getenv("pcd_decision_log_url", "http://example.com/decision_log")
    response = requests.get(endpoint)
    response.raise_for_status()
    return f"Decision log data extracted: {response.text[:100]}"


@op
def ha_hierarchy(start_pcd_extract_2: str) -> str:
    """Extract health authority hierarchy data from PCD API."""
    endpoint = os.getenv("pcd_ha_hierarchy_url", "http://example.com/ha_hierarchy")
    response = requests.get(endpoint)
    response.raise_for_status()
    return f"HA hierarchy data extracted: {response.text[:100]}"


@op
def uppc_budget(start_pcd_extract_2: str) -> str:
    """Extract UPCC budget data from PCD API."""
    endpoint = os.getenv("pcd_upcc_budget_url", "http://example.com/upcc_budget")
    response = requests.get(endpoint)
    response.raise_for_status()
    return f"UPCC budget data extracted: {response.text[:100]}"


@op
def chc_budget(start_pcd_extract_2: str) -> str:
    """Extract CHC budget data from PCD API."""
    endpoint = os.getenv("pcd_chc_budget_url", "http://example.com/chc_budget")
    response = requests.get(endpoint)
    response.raise_for_status()
    return f"CHC budget data extracted: {response.text[:100]}"


@op
def pcn_budget(start_pcd_extract_2: str) -> str:
    """Extract PCN budget data from PCD API."""
    endpoint = os.getenv("pcd_pcn_budget_url", "http://example.com/pcn_budget")
    response = requests.get(endpoint)
    response.raise_for_status()
    return f"PCN budget data extracted: {response.text[:100]}"


@op
def nppcc_budget(start_pcd_extract_2: str) -> str:
    """Extract NPPCC budget data from PCD API."""
    endpoint = os.getenv("pcd_nppcc_budget_url", "http://example.com/nppcc_budget")
    response = requests.get(endpoint)
    response.raise_for_status()
    return f"NPPCC budget data extracted: {response.text[:100]}"


@op
def pcd_file_upload(
    provincial_risk_tracking: str,
    decision_log: str,
    ha_hierarchy: str,
    hr_records: str,
    uppc_budget: str,
    chc_budget: str,
    pcn_budget: str,
    nppcc_budget: str,
) -> str:
    """Upload and process PCD files using Kubernetes job."""
    job_template_file = os.getenv("pcd_job", "pcd_job.yaml")
    # Minimal stub: simulate running a Kubernetes job
    result = subprocess.run(
        ["kubectl", "apply", "-f", job_template_file], capture_output=True, text=True
    )
    if result.returncode != 0:
        raise Exception(f"Kubernetes job failed: {result.stderr}")
    return "PCD files uploaded"


@op
def etl_notification(pcd_file_upload: str) -> str:
    """Send email notification based on pipeline execution results."""
    # Minimal stub: simulate sending an email
    print("Sending email notification: ETL pipeline completed successfully")
    return "Notification sent"


@job
def pcd_etl():
    sftp_checked = check_pcd_sftp_folder()
    shared_folder_checked = check_pcd_shared_folder(sftp_checked)
    extract_1_started = start_pcd_extract_1(shared_folder_checked)

    status_tracker_data = status_tracker(extract_1_started)
    financial_expense_data = financial_expense(extract_1_started)
    upcc_financial_data = upcc_financial_reportingr(extract_1_started)
    chc_financial_data = chc_financial_reporting(extract_1_started)
    pcn_financial_data = pcn_financial_reporting(extract_1_started)
    nppcc_financial_data = nppcc_financial_reporting(extract_1_started)
    fiscal_dates_data = fiscal_year_reporting_dates(extract_1_started)
    upcc_pcps_data = upcc_primary_care_patient_services(extract_1_started)
    chc_pcps_data = chc_primary_care_patient_services(extract_1_started)
    practitioner_mapping_data = practitioner_role_mapping(extract_1_started)

    extract_2_started = start_pcd_extract_2(
        status_tracker_data,
        financial_expense_data,
        upcc_financial_data,
        chc_financial_data,
        pcn_financial_data,
        nppcc_financial_data,
        fiscal_dates_data,
        upcc_pcps_data,
        chc_pcps_data,
        practitioner_mapping_data,
    )

    hr_data = hr_records(extract_2_started)
    provincial_risk_data = provincial_risk_tracking(extract_2_started)
    decision_log_data = decision_log(extract_2_started)
    ha_hierarchy_data = ha_hierarchy(extract_2_started)
    uppc_budget_data = uppc_budget(extract_2_started)
    chc_budget_data = chc_budget(extract_2_started)
    pcn_budget_data = pcn_budget(extract_2_started)
    nppcc_budget_data = nppcc_budget(extract_2_started)

    files_uploaded = pcd_file_upload(
        provincial_risk_data,
        decision_log_data,
        ha_hierarchy_data,
        hr_data,
        uppc_budget_data,
        chc_budget_data,
        pcn_budget_data,
        nppcc_budget_data,
    )

    etl_notification(files_uploaded)


if __name__ == "__main__":
    pcd_etl.execute_in_process()