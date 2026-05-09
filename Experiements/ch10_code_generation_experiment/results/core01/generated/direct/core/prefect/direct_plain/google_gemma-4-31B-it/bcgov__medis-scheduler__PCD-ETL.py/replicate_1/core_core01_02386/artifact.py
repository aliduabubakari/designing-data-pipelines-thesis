import subprocess
import requests
from prefect import flow, task

# Mocking variable values as they would be provided by a config or environment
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
def run_kubernetes_job(job_template):
    """Mechanism: container_run - Executes a K8s job via kubectl"""
    print(f"Running Kubernetes job using template: {job_template}")
    # In a real scenario, this would be: subprocess.run(["kubectl", "apply", "-f", job_template], check=True)
    return f"Job {job_template} completed successfully"

@task
def perform_http_request(endpoint):
    """Mechanism: http_request - Performs an API call to extract data"""
    print(f"Extracting data from: {endpoint}")
    # response = requests.get(endpoint, timeout=30)
    # response.raise_for_status()
    return f"Data extracted from {endpoint}"

@task
def start_extract_phase(phase_name):
    """Mechanism: shell_command/orchestrator - Logic to trigger extraction phase"""
    print(f"Starting PCD Extraction Phase {phase_name}")
    return f"Phase {phase_name} initialized"

@task
def send_etl_notification(status):
    """Mechanism: notification - Sends email/log notification"""
    print(f"Sending ETL Notification. Status: {status}")
    return "Notification sent"

@flow(name="pcd-etl")
def pcd_etl_flow():
    # 1. Sequential Checks
    sftp_check = run_kubernetes_job(VARS["pcd_emtysftp_job"])
    shared_folder_check = run_kubernetes_job(VARS["pcd_emtydir_job"])
    
    # 2. Start Phase 1
    phase1_trigger = start_extract_phase("1")
    
    # 3. Fan-out: Phase 1 Extractions
    extract_1_tasks = [
        perform_http_request(VARS["pcd_status_tracker_url"]),
        perform_http_request(VARS["pcd_financial_expense_url"]),
        perform_http_request(VARS["pcd_upcc_financial_reporting_url"]),
        perform_http_request(VARS["pcd_chc_financial_reporting_url"]),
        perform_http_request(VARS["pcd_pcn_financial_reporting_url"]),
        perform_http_request(VARS["pcd_nppcc_financial_reporting_url"]),
        perform_http_request(VARS["pcd_fiscal_year_reporting_dates_url"]),
        perform_http_request(VARS["pcd_upcc_pcps_url"]),
        perform_http_request(VARS["pcd_chc_pcps_url"]),
        perform_http_request(VARS["pcd_practitioner_role_mapping_url"]),
    ]
    
    # Submit Phase 1 tasks in parallel
    phase1_futures = [t.submit() for t in extract_1_tasks]
    
    # Wait for all Phase 1 tasks to complete (Fan-in)
    phase1_results = [f.result() for f in phase1_futures]
    
    # 4. Start Phase 2
    phase2_trigger = start_extract_phase("2")
    
    # 5. Fan-out: Phase 2 Extractions
    extract_2_tasks = [
        perform_http_request(VARS["pcd_provincial_risk_tracking_url"]),
        perform_http_request(VARS["pcd_decision_log_url"]),
        perform_http_request(VARS["pcd_ha_hierarchy_url"]),
        perform_http_request(VARS["pcd_hr_records_url"]),
        perform_http_request(VARS["pcd_upcc_budget_url"]),
        perform_http_request(VARS["pcd_chc_budget_url"]),
        perform_http_request(VARS["pcd_pcn_budget_url"]),
        perform_http_request(VARS["pcd_nppcc_budget_url"]),
    ]
    
    # Submit Phase 2 tasks in parallel
    phase2_futures = [t.submit() for t in extract_2_tasks]
    
    # Wait for all Phase 2 tasks to complete (Fan-in)
    phase2_results = [f.result() for f in phase2_futures]
    
    # 6. Final Processing
    upload_result = run_kubernetes_job(VARS["pcd_job"])
    
    # 7. Notification
    send_etl_notification("Success")

if __name__ == "__main__":
    # To schedule this flow, create a deployment:
    # prefect deployment describe 'pcd-etl'
    # Or use: flow.serve(cron="0 0 * * *") for a daily schedule.
    pcd_etl_flow()