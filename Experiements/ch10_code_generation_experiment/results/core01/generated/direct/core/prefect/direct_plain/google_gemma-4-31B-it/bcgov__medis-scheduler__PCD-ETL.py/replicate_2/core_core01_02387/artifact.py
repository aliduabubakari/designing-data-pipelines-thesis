import subprocess
import requests
from prefect import flow, task

# Mocking variable values as they would be provided by a configuration system or Prefect Variables
VARS = {
    "pcd_emtysftp_job": "sftp_check_job.yaml",
    "pcd_emtydir_job": "shared_folder_check_job.yaml",
    "pcd_financial_expense_url": "https://api.pcd.gov/financial_expense",
    "pcd_upcc_financial_reporting_url": "https://api.pcd.gov/upcc_financial",
    "pcd_chc_financial_reporting_url": "https://api.pcd.gov/chc_financial",
    "pcd_pcn_financial_reporting_url": "https://api.pcd.gov/pcn_financial",
    "pcd_nppcc_financial_reporting_url": "https://api.pcd.gov/nppcc_financial",
    "pcd_fiscal_year_reporting_dates_url": "https://api.pcd.gov/fiscal_dates",
    "pcd_upcc_pcps_url": "https://api.pcd.gov/upcc_pcps",
    "pcd_chc_pcps_url": "https://api.pcd.gov/chc_pcps",
    "pcd_practitioner_role_mapping_url": "https://api.pcd.gov/practitioner_mapping",
    "pcd_status_tracker_url": "https://api.pcd.gov/status_tracker",
    "pcd_hr_records_url": "https://api.pcd.gov/hr_records",
    "pcd_provincial_risk_tracking_url": "https://api.pcd.gov/risk_tracking",
    "pcd_decision_log_url": "https://api.pcd.gov/decision_log",
    "pcd_ha_hierarchy_url": "https://api.pcd.gov/ha_hierarchy",
    "pcd_upcc_budget_url": "https://api.pcd.gov/upcc_budget",
    "pcd_chc_budget_url": "https://api.pcd.gov/chc_budget",
    "pcd_pcn_budget_url": "https://api.pcd.gov/pcn_budget",
    "pcd_nppcc_budget_url": "https://api.pcd.gov/nppcc_budget",
    "pcd_job": "pcd_upload_job.yaml",
}

@task
def run_container_job(job_template_file: str, step_name: str):
    """Mechanism: container_run - Simulates running a Kubernetes job via shell."""
    print(f"Executing Kubernetes job {step_name} using template {job_template_file}...")
    # In a real scenario, this would be: subprocess.run(["kubectl", "apply", "-f", job_template_file], check=True)
    return f"{step_name} completed successfully"

@task
def perform_http_request(endpoint: str, step_name: str):
    """Mechanism: http_request - Performs an HTTP GET request to the PCD API."""
    print(f"Extracting data for {step_name} from {endpoint}...")
    # response = requests.get(endpoint, timeout=30)
    # response.raise_for_status()
    return f"Data extracted for {step_name}"

@task
def start_extract_phase(phase: int):
    """Orchestration step to mark the start of an extraction phase."""
    print(f"Starting PCD Extract Phase {phase}...")
    return f"Phase {phase} initiated"

@task
def send_notification(status: str):
    """Mechanism: notification - Sends a notification regarding the pipeline status."""
    print(f"NOTIFICATION: PCD-ETL Pipeline finished with status: {status}")
    return "Notification sent"

@flow(name="pcd-etl")
def pcd_etl_flow():
    """
    ETL pipeline for PCD data.
    Topology: Fan-out/Fan-in.
    Deployment Scheduling: This flow can be scheduled via Prefect deployments (e.g., using a Cron schedule).
    """
    # Sequential Initial Checks
    sftp_check = run_container_job(VARS["pcd_emtysftp_job"], "Check_PCD_SFTP_Folder")
    shared_folder_check = run_container_job(VARS["pcd_emtydir_job"], "Check_PCD_Shared_Folder")
    
    # Dependency: Check_PCD_SFTP_Folder -> Check_PCD_Shared_Folder
    # We ensure the first finishes before the second starts
    _ = shared_folder_check.wait()

    # Start Phase 1
    phase1_trigger = start_extract_phase(1)

    # Fan-out Phase 1
    # These tasks depend on Start_PCD_Extract_1
    p1_tasks = [
        (perform_http_request, VARS["pcd_status_tracker_url"], "Status_Tracker"),
        (perform_http_request, VARS["pcd_financial_expense_url"], "Financial_Expense"),
        (perform_http_request, VARS["pcd_upcc_financial_reporting_url"], "UPCC_Financial_Reportingr"),
        (perform_http_request, VARS["pcd_chc_financial_reporting_url"], "CHC_Financial_reporting"),
        (perform_http_request, VARS["pcd_pcn_financial_reporting_url"], "PCN_Financial_Reporting"),
        (perform_http_request, VARS["pcd_nppcc_financial_reporting_url"], "NPPCC_Financial_Reporting"),
        (perform_http_request, VARS["pcd_fiscal_year_reporting_dates_url"], "Fiscal_Year_Reporting_Dates"),
        (perform_http_request, VARS["pcd_upcc_pcps_url"], "UPCC_Primary_Care_Patient_Services"),
        (perform_http_request, VARS["pcd_chc_pcps_url"], "CHC_Primary_Care_Patient_Services"),
        (perform_http_request, VARS["pcd_practitioner_role_mapping_url"], "Practitioner_Role_Mapping"),
    ]

    p1_futures = []
    for func, url, name in p1_tasks:
        p1_futures.append(func.submit(url, name))

    # Fan-in Phase 1 results to trigger Phase 2
    # Start_PCD_Extract_2 depends on all Phase 1 tasks
    phase2_trigger = start_extract_phase(2)
    # Ensure all p1_futures are resolved before phase2_trigger
    # In Prefect 2.x, passing the futures as arguments to the next task creates the dependency
    phase2_trigger_future = phase2_trigger.submit(wait_for=p1_futures)

    # Fan-out Phase 2
    p2_tasks = [
        (perform_http_request, VARS["pcd_provincial_risk_tracking_url"], "Provincial_Risk_Tracking"),
        (perform_http_request, VARS["pcd_decision_log_url"], "Decision_Log"),
        (perform_http_request, VARS["pcd_ha_hierarchy_url"], "HA_Hierarchy"),
        (perform_http_request, VARS["pcd_hr_records_url"], "HR_Records"),
        (perform_http_request, VARS["pcd_upcc_budget_url"], "UPPC_Budget"),
        (perform_http_request, VARS["pcd_chc_budget_url"], "CHC_Budget"),
        (perform_http_request, VARS["pcd_pcn_budget_url"], "PCN_Budget"),
        (perform_http_request, VARS["pcd_nppcc_budget_url"], "NPPCC_Budget"),
    ]

    p2_futures = []
    for func, url, name in p2_tasks:
        p2_futures.append(func.submit(url, name, wait_for=[phase2_trigger_future]))

    # Fan-in Phase 2 results to File Upload
    file_upload = run_container_job(VARS["pcd_job"], "PCD_file_upload")
    file_upload_future = file_upload.submit(wait_for=p2_futures)

    # Final Notification
    notification = send_notification("SUCCESS")
    notification.submit(wait_for=[file_upload_future])

if __name__ == "__main__":
    pcd_etl_flow()