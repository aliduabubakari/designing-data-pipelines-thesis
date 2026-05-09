import requests
import subprocess
from prefect import flow, task

@task
def run_kubernetes_job(job_template_file: str):
    """Mechanism: container_run - Simulates running a Kubernetes job via shell command."""
    print(f"Executing Kubernetes job using template: {job_template_file}")
    # In a real scenario, this would call kubectl or a K8s Python client
    result = subprocess.run(["echo", f"Running K8s job {job_template_file}"], capture_output=True, text=True)
    return result.stdout.strip()

@task
def perform_http_request(endpoint: str):
    """Mechanism: http_request - Performs an HTTP request to the specified endpoint."""
    print(f"Requesting data from: {endpoint}")
    # Using a mock response for executable demonstration
    # response = requests.get(endpoint)
    # response.raise_for_status()
    # return response.json()
    return {"status": "success", "endpoint": endpoint}

@task
def start_extract_phase(phase: int):
    """Mechanism: shell_command - Orchestration step to signal start of extraction phase."""
    print(f"Starting PCD Extract Phase {phase}...")
    return f"Phase {phase} initiated"

@task
def send_etl_notification(status: str):
    """Mechanism: notification - Sends email notification."""
    print(f"Sending ETL Notification: Pipeline finished with status: {status}")
    return "Notification sent"

@flow(name="pcd-etl")
def pcd_etl_flow():
    # Configuration (Simulating {{var.value...}})
    vars = {
        "pcd_emtysftp_job": "sftp_check_template.yaml",
        "pcd_emtydir_job": "shared_folder_check_template.yaml",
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
        "pcd_job": "pcd_upload_process_template.yaml"
    }

    # Sequential Start
    run_kubernetes_job(vars["pcd_emtysftp_job"])
    run_kubernetes_job(vars["pcd_emtydir_job"])
    
    # Phase 1
    start_extract_1 = start_extract_phase(1)

    # Fan-out 1: First set of API extractions
    extract_1_tasks = [
        perform_http_request(vars["pcd_status_tracker_url"]),
        perform_http_request(vars["pcd_financial_expense_url"]),
        perform_http_request(vars["pcd_upcc_financial_reporting_url"]),
        perform_http_request(vars["pcd_chc_financial_reporting_url"]),
        perform_http_request(vars["pcd_pcn_financial_reporting_url"]),
        perform_http_request(vars["pcd_nppcc_financial_reporting_url"]),
        perform_http_request(vars["pcd_fiscal_year_reporting_dates_url"]),
        perform_http_request(vars["pcd_upcc_pcps_url"]),
        perform_http_request(vars["pcd_chc_pcps_url"]),
        perform_http_request(vars["pcd_practitioner_role_mapping_url"]),
    ]
    
    # Submit for parallelism
    futures_1 = [t.submit() if hasattr(t, 'submit') else t for t in extract_1_tasks] 
    # Note: In Prefect 2.x, we call .submit() on the task function, not the result.
    # Correcting to call .submit() on the task function:
    
    # Redefining the fan-out correctly for Prefect 2.x
    endpoints_1 = [
        vars["pcd_status_tracker_url"], vars["pcd_financial_expense_url"],
        vars["pcd_upcc_financial_reporting_url"], vars["pcd_chc_financial_reporting_url"],
        vars["pcd_pcn_financial_reporting_url"], vars["pcd_nppcc_financial_reporting_url"],
        vars["pcd_fiscal_year_reporting_dates_url"], vars["pcd_upcc_pcps_url"],
        vars["pcd_chc_pcps_url"], vars["pcd_practitioner_role_mapping_url"]
    ]
    futures_1 = [perform_http_request.submit(url) for url in endpoints_1]
    
    # Fan-in 1
    [f.result() for f in futures_1]

    # Phase 2
    start_extract_2 = start_extract_phase(2)

    # Fan-out 2: Second set of API extractions
    endpoints_2 = [
        vars["pcd_provincial_risk_tracking_url"], vars["pcd_decision_log_url"],
        vars["pcd_ha_hierarchy_url"], vars["pcd_hr_records_url"],
        vars["pcd_upcc_budget_url"], vars["pcd_chc_budget_url"],
        vars["pcd_pcn_budget_url"], vars["pcd_nppcc_budget_url"]
    ]
    futures_2 = [perform_http_request.submit(url) for url in endpoints_2]
    
    # Fan-in 2
    [f.result() for f in futures_2]

    # Final Processing
    run_kubernetes_job(vars["pcd_job"])
    
    # Notification
    send_etl_notification("SUCCESS")

if __name__ == "__main__":
    # To schedule this flow, create a deployment:
    # prefect deployment build ./pcd_etl.py:pcd_etl_flow -n pcd-etl-deployment
    # prefect deployment apply pcd-etl-deployment.yaml
    pcd_etl_flow()