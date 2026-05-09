from dagster import op, job, In, Nothing
import requests
import subprocess
import smtplib
from email.mime.text import MIMEText
from kubernetes import client, config

@op(required_resource_keys={"kubernetes"})
def check_pcd_sftp_folder(context):
    job_template_file = context.resources.kubernetes.job_template_file
    context.log.info(f"Running Kubernetes job with template: {job_template_file}")
    # Placeholder for actual Kubernetes job execution
    config.load_incluster_config()
    batch_v1 = client.BatchV1Api()
    # Assume job_template_file contains a valid Kubernetes Job definition
    # For now, we'll just log and return
    context.log.info("Check_PCD_SFTP_Folder completed")

@op(required_resource_keys={"kubernetes"})
def check_pcd_shared_folder(context):
    job_template_file = context.resources.kubernetes.job_template_file
    context.log.info(f"Running Kubernetes job with template: {job_template_file}")
    # Placeholder for actual Kubernetes job execution
    config.load_incluster_config()
    batch_v1 = client.BatchV1Api()
    context.log.info("Check_PCD_Shared_Folder completed")

@op
def start_pcd_extract_1(context):
    context.log.info("Starting first phase of PCD data extraction")
    # Since mechanism is unknown, we'll just log and proceed
    return True

@op(ins={"upstream": In(Nothing)})
def status_tracker(context):
    endpoint = context.resources.api_endpoints.status_tracker_url
    context.log.info(f"Extracting status tracker data from {endpoint}")
    response = requests.get(endpoint)
    response.raise_for_status()
    context.log.info("Status tracker data extracted successfully")
    return response.json()

@op(ins={"upstream": In(Nothing)})
def financial_expense(context):
    endpoint = context.resources.api_endpoints.financial_expense_url
    context.log.info(f"Extracting financial expense data from {endpoint}")
    response = requests.get(endpoint)
    response.raise_for_status()
    context.log.info("Financial expense data extracted successfully")
    return response.json()

@op(ins={"upstream": In(Nothing)})
def upcc_financial_reportingr(context):
    endpoint = context.resources.api_endpoints.upcc_financial_reporting_url
    context.log.info(f"Extracting UPCC financial reporting data from {endpoint}")
    response = requests.get(endpoint)
    response.raise_for_status()
    context.log.info("UPCC financial reporting data extracted successfully")
    return response.json()

@op(ins={"upstream": In(Nothing)})
def chc_financial_reporting(context):
    endpoint = context.resources.api_endpoints.chc_financial_reporting_url
    context.log.info(f"Extracting CHC financial reporting data from {endpoint}")
    response = requests.get(endpoint)
    response.raise_for_status()
    context.log.info("CHC financial reporting data extracted successfully")
    return response.json()

@op(ins={"upstream": In(Nothing)})
def pcn_financial_reporting(context):
    endpoint = context.resources.api_endpoints.pcn_financial_reporting_url
    context.log.info(f"Extracting PCN financial reporting data from {endpoint}")
    response = requests.get(endpoint)
    response.raise_for_status()
    context.log.info("PCN financial reporting data extracted successfully")
    return response.json()

@op(ins={"upstream": In(Nothing)})
def nppcc_financial_reporting(context):
    endpoint = context.resources.api_endpoints.nppcc_financial_reporting_url
    context.log.info(f"Extracting NPPCC financial reporting data from {endpoint}")
    response = requests.get(endpoint)
    response.raise_for_status()
    context.log.info("NPPCC financial reporting data extracted successfully")
    return response.json()

@op(ins={"upstream": In(Nothing)})
def fiscal_year_reporting_dates(context):
    endpoint = context.resources.api_endpoints.fiscal_year_reporting_dates_url
    context.log.info(f"Extracting fiscal year reporting dates from {endpoint}")
    response = requests.get(endpoint)
    response.raise_for_status()
    context.log.info("Fiscal year reporting dates extracted successfully")
    return response.json()

@op(ins={"upstream": In(Nothing)})
def upcc_primary_care_patient_services(context):
    endpoint = context.resources.api_endpoints.upcc_pcps_url
    context.log.info(f"Extracting UPCC primary care patient services data from {endpoint}")
    response = requests.get(endpoint)
    response.raise_for_status()
    context.log.info("UPCC primary care patient services data extracted successfully")
    return response.json()

@op(ins={"upstream": In(Nothing)})
def chc_primary_care_patient_services(context):
    endpoint = context.resources.api_endpoints.chc_pcps_url
    context.log.info(f"Extracting CHC primary care patient services data from {endpoint}")
    response = requests.get(endpoint)
    response.raise_for_status()
    context.log.info("CHC primary care patient services data extracted successfully")
    return response.json()

@op(ins={"upstream": In(Nothing)})
def practitioner_role_mapping(context):
    endpoint = context.resources.api_endpoints.practitioner_role_mapping_url
    context.log.info(f"Extracting practitioner role mapping data from {endpoint}")
    response = requests.get(endpoint)
    response.raise_for_status()
    context.log.info("Practitioner role mapping data extracted successfully")
    return response.json()

@op(ins={
    "status_tracker": In(Nothing),
    "financial_expense": In(Nothing),
    "upcc_financial_reportingr": In(Nothing),
    "chc_financial_reporting": In(Nothing),
    "pcn_financial_reporting": In(Nothing),
    "nppcc_financial_reporting": In(Nothing),
    "fiscal_year_reporting_dates": In(Nothing),
    "upcc_primary_care_patient_services": In(Nothing),
    "chc_primary_care_patient_services": In(Nothing),
    "practitioner_role_mapping": In(Nothing)
})
def start_pcd_extract_2(context):
    context.log.info("Starting second phase of PCD data extraction")
    # Since mechanism is unknown, we'll just log and proceed
    return True

@op(ins={"upstream": In(Nothing)})
def provincial_risk_tracking(context):
    endpoint = context.resources.api_endpoints.provincial_risk_tracking_url
    context.log.info(f"Extracting provincial risk tracking data from {endpoint}")
    response = requests.get(endpoint)
    response.raise_for_status()
    context.log.info("Provincial risk tracking data extracted successfully")
    return response.json()

@op(ins={"upstream": In(Nothing)})
def decision_log(context):
    endpoint = context.resources.api_endpoints.decision_log_url
    context.log.info(f"Extracting decision log data from {endpoint}")
    response = requests.get(endpoint)
    response.raise_for_status()
    context.log.info("Decision log data extracted successfully")
    return response.json()

@op(ins={"upstream": In(Nothing)})
def ha_hierarchy(context):
    endpoint = context.resources.api_endpoints.ha_hierarchy_url
    context.log.info(f"Extracting health authority hierarchy data from {endpoint}")
    response = requests.get(endpoint)
    response.raise_for_status()
    context.log.info("Health authority hierarchy data extracted successfully")
    return response.json()

@op(ins={"upstream": In(Nothing)})
def hr_records(context):
    endpoint = context.resources.api_endpoints.hr_records_url
    context.log.info(f"Extracting HR records data from {endpoint}")
    response = requests.get(endpoint)
    response.raise_for_status()
    context.log.info("HR records data extracted successfully")
    return response.json()

@op(ins={"upstream": In(Nothing)})
def uppc_budget(context):
    endpoint = context.resources.api_endpoints.upcc_budget_url
    context.log.info(f"Extracting UPCC budget data from {endpoint}")
    response = requests.get(endpoint)
    response.raise_for_status()
    context.log.info("UPCC budget data extracted successfully")
    return response.json()

@op(ins={"upstream": In(Nothing)})
def chc_budget(context):
    endpoint = context.resources.api_endpoints.chc_budget_url
    context.log.info(f"Extracting CHC budget data from {endpoint}")
    response = requests.get(endpoint)
    response.raise_for_status()
    context.log.info("CHC budget data extracted successfully")
    return response.json()

@op(ins={"upstream": In(Nothing)})
def pcn_budget(context):
    endpoint = context.resources.api_endpoints.pcn_budget_url
    context.log.info(f"Extracting PCN budget data from {endpoint}")
    response = requests.get(endpoint)
    response.raise_for_status()
    context.log.info("PCN budget data extracted successfully")
    return response.json()

@op(ins={"upstream": In(Nothing)})
def nppcc_budget(context):
    endpoint = context.resources.api_endpoints.nppcc_budget_url
    context.log.info(f"Extracting NPPCC budget data from {endpoint}")
    response = requests.get(endpoint)
    response.raise_for_status()
    context.log.info("NPPCC budget data extracted successfully")
    return response.json()

@op(ins={
    "provincial_risk_tracking": In(Nothing),
    "decision_log": In(Nothing),
    "ha_hierarchy": In(Nothing),
    "hr_records": In(Nothing),
    "uppc_budget": In(Nothing),
    "chc_budget": In(Nothing),
    "pcn_budget": In(Nothing),
    "nppcc_budget": In(Nothing)
}, required_resource_keys={"kubernetes"})
def pcd_file_upload(context):
    job_template_file = context.resources.kubernetes.job_template_file
    context.log.info(f"Running Kubernetes job with template: {job_template_file}")
    # Placeholder for actual Kubernetes job execution
    config.load_incluster_config()
    batch_v1 = client.BatchV1Api()
    context.log.info("PCD file upload completed")

@op(required_resource_keys={"email"})
def etl_notification(context):
    context.log.info("Sending ETL notification email")
    email_config = context.resources.email
    msg = MIMEText("ETL pipeline execution completed.")
    msg['Subject'] = 'ETL Pipeline Notification'
    msg['From'] = email_config.sender
    msg['To'] = email_config.recipient
    
    with smtplib.SMTP(email_config.smtp_server, email_config.smtp_port) as server:
        server.login(email_config.username, email_config.password)
        server.send_message(msg)
    context.log.info("Notification sent successfully")

@job
def pcd_etl():
    sftp_check = check_pcd_sftp_folder()
    shared_folder_check = check_pcd_shared_folder(sftp_check)
    extract_1 = start_pcd_extract_1(shared_folder_check)
    
    status_tracker_data = status_tracker(extract_1)
    financial_expense_data = financial_expense(extract_1)
    upcc_financial_data = upcc_financial_reportingr(extract_1)
    chc_financial_data = chc_financial_reporting(extract_1)
    pcn_financial_data = pcn_financial_reporting(extract_1)
    nppcc_financial_data = nppcc_financial_reporting(extract_1)
    fiscal_dates_data = fiscal_year_reporting_dates(extract_1)
    upcc_pcps_data = upcc_primary_care_patient_services(extract_1)
    chc_pcps_data = chc_primary_care_patient_services(extract_1)
    practitioner_mapping_data = practitioner_role_mapping(extract_1)
    
    extract_2 = start_pcd_extract_2(
        status_tracker_data,
        financial_expense_data,
        upcc_financial_data,
        chc_financial_data,
        pcn_financial_data,
        nppcc_financial_data,
        fiscal_dates_data,
        upcc_pcps_data,
        chc_pcps_data,
        practitioner_mapping_data
    )
    
    provincial_risk_data = provincial_risk_tracking(extract_2)
    decision_log_data = decision_log(extract_2)
    ha_hierarchy_data = ha_hierarchy(extract_2)
    hr_records_data = hr_records(extract_2)
    uppc_budget_data = uppc_budget(extract_2)
    chc_budget_data = chc_budget(extract_2)
    pcn_budget_data = pcn_budget(extract_2)
    nppcc_budget_data = nppcc_budget(extract_2)
    
    file_upload = pcd_file_upload(
        provincial_risk_data,
        decision_log_data,
        ha_hierarchy_data,
        hr_records_data,
        uppc_budget_data,
        chc_budget_data,
        pcn_budget_data,
        nppcc_budget_data
    )
    
    etl_notification(file_upload)

if __name__ == "__main__":
    pcd_etl.execute_in_process()