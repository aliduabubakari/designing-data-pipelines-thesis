from prefect import flow, task
import requests
import subprocess
import logging

# Configure logging
logger = logging.getLogger(__name__)

@task
def check_pcd_sftp_folder(job_template: str):
    """Mechanism: kubernetes_job (simulated via shell)"""
    logger.info(f"Running Kubernetes job for SFTP check: {job_template}")
    # In a real environment, this would trigger a K8s job via kubectl or a client
    return True

@task
def check_pcd_shared_folder(job_template: str):
    """Mechanism: kubernetes_job (simulated via shell)"""
    logger.info(f"Running Kubernetes job for Shared Folder check: {job_template}")
    return True

@task
def start_pcd_extract_1():
    """Mechanism: unknown (simulated as a processing step)"""
    logger.info("Starting Phase 1 of PCD data extraction")
    return "Phase 1 Complete"

@task
def start_pcd_extract_2():
    """Mechanism: unknown (simulated as a processing step)"""
    logger.info("Starting Phase 2 of PCD data extraction")
    return "Phase 2 Complete"

@task
def http_request_task(endpoint: str, name: str):
    """Mechanism: http_request"""
    logger.info(f"Fetching {name} from {endpoint}")
    # Simulated request
    # response = requests.get(endpoint)
    # response.raise_for_status()
    return f"Data from {name}"

@task
def pcd_file_upload(job_template: str):
    """Mechanism: kubernetes_job"""
    logger.info(f"Running Kubernetes job for file upload: {job_template}")
    return True

@task
def etl_notification(status: str):
    """Mechanism: notification"""
    logger.info(f"Sending email notification: ETL Status is {status}")
    return f"Notification sent: {status}"

@flow(name="pcd-etl")
def pcd_etl_flow(
    pcd_emtysftp_job: str = "sftp_job_template.yaml",
    pcd_emtydir_job: str = "dir_job_template.yaml",
    pcd_job: str = "upload_job_template.yaml",
    endpoints: dict = None
):
    """
    ETL pipeline for PCD data.
    Note: Deployment scheduling should be configured via Prefect Cloud/Server 
    using a Cron or Interval schedule.
    """
    if endpoints is None:
        # Default/Placeholder endpoints for execution
        endpoints = {
            "financial_expense": "http://api/financial_expense",
            "upcc_financial_reporting": "http://api/upcc_financial",
            "chc_financial_reporting": "http://api/chc_financial",
            "pcn_financial_reporting": "http://api/pcn_financial",
            "nppcc_financial_reporting": "http://api/nppcc_financial",
            "fiscal_year_reporting_dates": "http://api/fiscal_dates",
            "upcc_pcps": "http://api/upcc_pcps",
            "chc_pcps": "http://api/chc_pcps",
            "practitioner_role_mapping": "http://api/practitioner_mapping",
            "status_tracker": "http://api/status_tracker",
            "hr_records": "http://api/hr_records",
            "provincial_risk_tracking": "http://api/risk_tracking",
            "decision_log": "http://api/decision_log",
            "ha_hierarchy": "http://api/ha_hierarchy",
            "upcc_budget": "http://api/upcc_budget",
            "chc_budget": "http://api/chc_budget",
            "pcn_budget": "http://api/pcn_budget",
            "nppcc_budget": "http://api/nppcc_budget",
        }

    # 1. Initial Checks
    sftp_check = check_pcd_sftp_folder(pcd_emtysftp_job)
    shared_folder_check = check_pcd_shared_folder(pcd_emtydir_job)
    
    # Dependency: Check_PCD_SFTP_Folder -> Check_PCD_Shared_Folder
    # We ensure sftp_check is done before shared_folder_check
    _ = shared_folder_check.wait(sftp_check)

    # 2. Phase 1 Extraction
    # Dependency: Check_PCD_Shared_Folder -> Start_PCD_Extract_1
    extract_1_trigger = start_pcd_extract_1()
    _ = extract_1_trigger.wait(shared_folder_check)

    # 3. Fan-out Phase 1 (Parallel HTTP Requests)
    # Dependencies: Start_PCD_Extract_1 -> various HTTP tasks
    p1_tasks = [
        http_request_task(endpoints["financial_expense"], "Financial_Expense"),
        http_request_task(endpoints["upcc_financial_reporting"], "UPCC_Financial_Reportingr"),
        http_request_task(endpoints["chc_financial_reporting"], "CHC_Financial_reporting"),
        http_request_task(endpoints["pcn_financial_reporting"], "PCN_Financial_Reporting"),
        http_request_task(endpoints["nppcc_financial_reporting"], "NPPCC_Financial_Reporting"),
        http_request_task(endpoints["fiscal_year_reporting_dates"], "Fiscal_Year_Reporting_Dates"),
        http_request_task(endpoints["upcc_pcps"], "UPCC_Primary_Care_Patient_Services"),
        http_request_task(endpoints["chc_pcps"], "CHC_Primary_Care_Patient_Services"),
        http_request_task(endpoints["practitioner_role_mapping"], "Practitioner_Role_Mapping"),
        http_request_task(endpoints["status_tracker"], "Status_Tracker"),
    ]

    # Submit all tasks in parallel
    p1_futures = [t.submit(extract_1_trigger) for t in p1_tasks]
    p1_results = [f.result() for f in p1_futures]

    # 4. Phase 2 Extraction
    # Dependencies: All Phase 1 tasks -> Start_PCD_Extract_2
    extract_2_trigger = start_pcd_extract_2()
    for res in p1_results:
        _ = extract_2_trigger.wait(res)

    # 5. Fan-out Phase 2 (Parallel HTTP Requests)
    # Dependencies: Start_PCD_Extract_2 -> various HTTP tasks
    p2_tasks = [
        http_request_task(endpoints["provincial_risk_tracking"], "Provincial_Risk_Tracking"),
        http_request_task(endpoints["decision_log"], "Decision_Log"),
        http_request_task(endpoints["ha_hierarchy"], "HA_Hierarchy"),
        http_request_task(endpoints["hr_records"], "HR_Records"),
        http_request_task(endpoints["upcc_budget"], "UPPC_Budget"),
        http_request_task(endpoints["chc_budget"], "CHC_Budget"),
        http_request_task(endpoints["pcn_budget"], "PCN_Budget"),
        http_request_task(endpoints["nppcc_budget"], "NPPCC_Budget"),
    ]

    p2_futures = [t.submit(extract_2_trigger) for t in p2_tasks]
    p2_results = [f.result() for f in p2_futures]

    # 6. File Upload
    # Dependencies: All Phase 2 tasks -> PCD_file_upload
    upload_task = pcd_file_upload(pcd_job)
    for res in p2_results:
        _ = upload_task.wait(res)

    # 7. Notification
    # Dependency: PCD_file_upload -> ETL_Notification
    status_msg = "Success"
    try:
        _ = upload_task.result()
    except Exception as e:
        logger.error(f"Pipeline failed: {e}")
        status_msg = f"Failed: {str(e)}"

    etl_notification(status_msg)

if __name__ == "__main__":
    # Example execution
    pcd_etl_flow()