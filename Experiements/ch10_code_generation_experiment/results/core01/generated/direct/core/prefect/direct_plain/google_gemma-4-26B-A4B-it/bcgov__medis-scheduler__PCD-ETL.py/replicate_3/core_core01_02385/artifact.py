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
    # In a real environment, this would interface with the K8s API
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
    return True

@task
def start_pcd_extract_2():
    """Mechanism: unknown (simulated as a processing step)"""
    logger.info("Starting Phase 2 of PCD data extraction")
    return True

@task
def http_request_task(endpoint: str, name: str):
    """Mechanism: http_request"""
    logger.info(f"Executing HTTP request for {name} at {endpoint}")
    # Simulated request logic
    # response = requests.get(endpoint)
    # response.raise_for_status()
    return f"data_from_{name}"

@task
def kubernetes_job_task(job_template: str, name: str):
    """Mechanism: kubernetes_job"""
    logger.info(f"Executing Kubernetes job {name} with template {job_template}")
    return True

@task
def etl_notification(status: str):
    """Mechanism: notification"""
    logger.info(f"Sending email notification: ETL Pipeline status is {status}")
    return True

@flow(name="pcd-etl")
def pcd_etl_flow(
    pcd_emtysftp_job: str = "sftp_job_template.yaml",
    pcd_emtydir_job: str = "emtydir_job_template.yaml",
    pcd_job: str = "pcd_upload_job_template.yaml",
    endpoints: dict = None
):
    """
    ETL pipeline for PCD data.
    Note: Deployment scheduling should be configured via Prefect Cloud/Server 
    using a Cron or Interval schedule as the specific type was not provided.
    """
    
    if endpoints is None:
        endpoints = {
            "financial_expense": "http://api/financial_expense",
            "upcc_financial_reporting": "http://api/upcc_financial_reporting",
            "chc_financial_reporting": "http://api/chc_financial_reporting",
            "pcn_financial_reporting": "http://api/pcn_financial_reporting",
            "nppcc_financial_reporting": "http://api/nppcc_financial_reporting",
            "fiscal_year_reporting_dates": "http://api/fiscal_year_dates",
            "upcc_pcps": "http://api/upcc_pcps",
            "chc_pcps": "http://api/chc_pcps",
            "practitioner_role_mapping": "http://api/practitioner_role",
            "status_tracker": "http://api/status_tracker",
            "hr_records": "http://api/hr_records",
            "provincial_risk_tracking": "http://api/provincial_risk",
            "decision_log": "http://api/decision_log",
            "ha_hierarchy": "http://api/ha_hierarchy",
            "upcc_budget": "http://api/upcc_budget",
            "chc_budget": "http://api/chc_budget",
            "pcn_budget": "http://api/pcn_budget",
            "nppcc_budget": "http://api/nppcc_budget",
        }

    try:
        # 1. Check SFTP
        sftp_ok = check_pcd_sftp_folder(pcd_emtysftp_job)
        
        # 2. Check Shared Folder (Depends on SFTP)
        shared_ok = check_pcd_shared_folder(pcd_emtydir_job)
        
        # 3. Start Phase 1 (Depends on Shared Folder)
        extract_1_trigger = start_pcd_extract_1()

        # 4. Fan-out Phase 1 (Parallel HTTP requests)
        # Dependencies for Start_PCD_Extract_2
        p1_tasks = [
            http_request_task(endpoints["status_tracker"], "Status_Tracker"),
            http_request_task(endpoints["financial_expense"], "Financial_Expense"),
            http_request_task(endpoints["upcc_financial_reporting"], "UPCC_Financial_Reportingr"),
            http_request_task(endpoints["chc_financial_reporting"], "CHC_Financial_reporting"),
            http_request_task(endpoints["pcn_financial_reporting"], "PCN_Financial_Reporting"),
            http_request_task(endpoints["nppcc_financial_reporting"], "NPPCC_Financial_Reporting"),
            http_request_task(endpoints["fiscal_year_reporting_dates"], "Fiscal_Year_Reporting_Dates"),
            http_request_task(endpoints["upcc_pcps"], "UPCC_Primary_Care_Patient_Services"),
            http_request_task(endpoints["chc_pcps"], "CHC_Primary_Care_Patient_Services"),
            http_request_task(endpoints["practitioner_role_mapping"], "Practitioner_Role_Mapping"),
        ]
        
        # Submit all tasks in parallel
        p1_results = [t.submit() for t in p1_tasks]
        
        # Wait for all Phase 1 tasks to complete before Phase 2
        # This acts as the gate for Start_PCD_Extract_2
        for res in p1_results:
            res.result()

        # 5. Start Phase 2
        extract_2_trigger = start_pcd_extract_2()

        # 6. Fan-out Phase 2 (Parallel HTTP requests)
        # Dependencies for PCD_file_upload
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

        p2_results = [t.submit() for t in p2_tasks]
        
        # Wait for all Phase 2 tasks to complete
        for res in p2_results:
            res.result()

        # 7. PCD File Upload (Depends on Phase 2 results)
        upload_result = kubernetes_job_task(pcd_job, "PCD_file_upload")
        upload_result.result()

        # 8. Success Notification
        etl_notification("SUCCESS")

    except Exception as e:
        logger.error(f"Pipeline failed: {e}")
        etl_notification(f"FAILURE: {str(e)}")
        raise e

if __name__ == "__main__":
    # Example execution
    pcd_etl_flow()