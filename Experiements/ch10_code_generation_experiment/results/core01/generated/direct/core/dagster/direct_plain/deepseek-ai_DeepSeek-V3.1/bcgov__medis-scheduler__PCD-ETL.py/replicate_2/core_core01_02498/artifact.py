from dagster import op, job, In, Nothing, get_dagster_logger
import requests
import subprocess
import time
import smtplib
from email.mime.text import MIMEText

logger = get_dagster_logger()

@op(required_resource_keys={"kubernetes"})
def check_pcd_sftp_folder(context):
    job_template = context.resources.kubernetes.get_job_template("pcd_emtysftp_job")
    context.resources.kubernetes.run_job(job_template)
    return "sftp_checked"

@op(required_resource_keys={"kubernetes"})
def check_pcd_shared_folder(context, _previous):
    job_template = context.resources.kubernetes.get_job_template("pcd_emtydir_job")
    context.resources.kubernetes.run_job(job_template)
    return "shared_folder_checked"

@op
def start_pcd_extract_1(_previous):
    logger.info("Starting first phase of PCD data extraction")
    return "extract_1_started"

@op
def status_tracker(context, _previous):
    endpoint = context.op_config.get("endpoint", "default_status_tracker_url")
    response = requests.get(endpoint)
    response.raise_for_status()
    return response.json()

@op
def financial_expense(context, _previous):
    endpoint = context.op_config.get("endpoint", "default_financial_expense_url")
    response = requests.get(endpoint)
    response.raise_for_status()
    return response.json()

@op
def upcc_financial_reportingr(context, _previous):
    endpoint = context.op_config.get("endpoint", "default_upcc_financial_reporting_url")
    response = requests.get(endpoint)
    response.raise_for_status()
    return response.json()

@op
def chc_financial_reporting(context, _previous):
    endpoint = context.op_config.get("endpoint", "default_chc_financial_reporting_url")
    response = requests.get(endpoint)
    response.raise_for_status()
    return response.json()

@op
def pcn_financial_reporting(context, _previous):
    endpoint = context.op_config.get("endpoint", "default_pcn_financial_reporting_url")
    response = requests.get(endpoint)
    response.raise_for_status()
    return response.json()

@op
def nppcc_financial_reporting(context, _previous):
    endpoint = context.op_config.get("endpoint", "default_nppcc_financial_reporting_url")
    response = requests.get(endpoint)
    response.raise_for_status()
    return response.json()

@op
def fiscal_year_reporting_dates(context, _previous):
    endpoint = context.op_config.get("endpoint", "default_fiscal_year_reporting_dates_url")
    response = requests.get(endpoint)
    response.raise_for_status()
    return response.json()

@op
def upcc_primary_care_patient_services(context, _previous):
    endpoint = context.op_config.get("endpoint", "default_upcc_pcps_url")
    response = requests.get(endpoint)
    response.raise_for_status()
    return response.json()

@op
def chc_primary_care_patient_services(context, _previous):
    endpoint = context.op_config.get("endpoint", "default_chc_pcps_url")
    response = requests.get(endpoint)
    response.raise_for_status()
    return response.json()

@op
def practitioner_role_mapping(context, _previous):
    endpoint = context.op_config.get("endpoint", "default_practitioner_role_mapping_url")
    response = requests.get(endpoint)
    response.raise_for_status()
    return response.json()

@op
def start_pcd_extract_2(
    status_tracker_result,
    financial_expense_result,
    upcc_financial_reportingr_result,
    chc_financial_reporting_result,
    pcn_financial_reporting_result,
    nppcc_financial_reporting_result,
    fiscal_year_reporting_dates_result,
    upcc_primary_care_patient_services_result,
    chc_primary_care_patient_services_result,
    practitioner_role_mapping_result
):
    logger.info("Starting second phase of PCD data extraction")
    return "extract_2_started"

@op
def provincial_risk_tracking(context, _previous):
    endpoint = context.op_config.get("endpoint", "default_provincial_risk_tracking_url")
    response = requests.get(endpoint)
    response.raise_for_status()
    return response.json()

@op
def decision_log(context, _previous):
    endpoint = context.op_config.get("endpoint", "default_decision_log_url")
    response = requests.get(endpoint)
    response.raise_for_status()
    return response.json()

@op
def ha_hierarchy(context, _previous):
    endpoint = context.op_config.get("endpoint", "default_ha_hierarchy_url")
    response = requests.get(endpoint)
    response.raise_for_status()
    return response.json()

@op
def hr_records(context, _previous):
    endpoint = context.op_config.get("endpoint", "default_hr_records_url")
    response = requests.get(endpoint)
    response.raise_for_status()
    return response.json()

@op
def uppc_budget(context, _previous):
    endpoint = context.op_config.get("endpoint", "default_upcc_budget_url")
    response = requests.get(endpoint)
    response.raise_for_status()
    return response.json()

@op
def chc_budget(context, _previous):
    endpoint = context.op_config.get("endpoint", "default_chc_budget_url")
    response = requests.get(endpoint)
    response.raise_for_status()
    return response.json()

@op
def pcn_budget(context, _previous):
    endpoint = context.op_config.get("endpoint", "default_pcn_budget_url")
    response = requests.get(endpoint)
    response.raise_for_status()
    return response.json()

@op
def nppcc_budget(context, _previous):
    endpoint = context.op_config.get("endpoint", "default_nppcc_budget_url")
    response = requests.get(endpoint)
    response.raise_for_status()
    return response.json()

@op(required_resource_keys={"kubernetes"})
def pcd_file_upload(
    context,
    provincial_risk_tracking_result,
    decision_log_result,
    ha_hierarchy_result,
    hr_records_result,
    uppc_budget_result,
    chc_budget_result,
    pcn_budget_result,
    nppcc_budget_result
):
    job_template = context.resources.kubernetes.get_job_template("pcd_job")
    context.resources.kubernetes.run_job(job_template)
    return "file_upload_complete"

@op(required_resource_keys={"email"})
def etl_notification(context, _previous):
    context.resources.email.send_notification("PCD ETL Pipeline completed successfully")
    return "notification_sent"

@job
def pcd_etl():
    sftp_check = check_pcd_sftp_folder()
    shared_check = check_pcd_shared_folder(sftp_check)
    extract_1 = start_pcd_extract_1(shared_check)
    
    status_tracker_result = status_tracker(extract_1)
    financial_expense_result = financial_expense(extract_1)
    upcc_financial_reportingr_result = upcc_financial_reportingr(extract_1)
    chc_financial_reporting_result = chc_financial_reporting(extract_1)
    pcn_financial_reporting_result = pcn_financial_reporting(extract_1)
    nppcc_financial_reporting_result = nppcc_financial_reporting(extract_1)
    fiscal_year_reporting_dates_result = fiscal_year_reporting_dates(extract_1)
    upcc_primary_care_patient_services_result = upcc_primary_care_patient_services(extract_1)
    chc_primary_care_patient_services_result = chc_primary_care_patient_services(extract_1)
    practitioner_role_mapping_result = practitioner_role_mapping(extract_1)
    
    extract_2 = start_pcd_extract_2(
        status_tracker_result,
        financial_expense_result,
        upcc_financial_reportingr_result,
        chc_financial_reporting_result,
        pcn_financial_reporting_result,
        nppcc_financial_reporting_result,
        fiscal_year_reporting_dates_result,
        upcc_primary_care_patient_services_result,
        chc_primary_care_patient_services_result,
        practitioner_role_mapping_result
    )
    
    provincial_risk_tracking_result = provincial_risk_tracking(extract_2)
    decision_log_result = decision_log(extract_2)
    ha_hierarchy_result = ha_hierarchy(extract_2)
    hr_records_result = hr_records(extract_2)
    uppc_budget_result = uppc_budget(extract_2)
    chc_budget_result = chc_budget(extract_2)
    pcn_budget_result = pcn_budget(extract_2)
    nppcc_budget_result = nppcc_budget(extract_2)
    
    file_upload = pcd_file_upload(
        provincial_risk_tracking_result,
        decision_log_result,
        ha_hierarchy_result,
        hr_records_result,
        uppc_budget_result,
        chc_budget_result,
        pcn_budget_result,
        nppcc_budget_result
    )
    
    etl_notification(file_upload)

if __name__ == "__main__":
    from dagster import ResourceDefinition
    import os
    
    class KubernetesResource:
        def get_job_template(self, template_name):
            return f"{template_name}_template"
        
        def run_job(self, job_template):
            logger.info(f"Running Kubernetes job: {job_template}")
            # Actual Kubernetes job execution would go here
    
    class EmailResource:
        def send_notification(self, message):
            logger.info(f"Sending email: {message}")
            # Actual email sending would go here
    
    result = pcd_etl.execute_in_process(
        resources={
            "kubernetes": ResourceDefinition.hardcoded_resource(KubernetesResource()),
            "email": ResourceDefinition.hardcoded_resource(EmailResource())
        },
        run_config={
            "ops": {
                "status_tracker": {"config": {"endpoint": os.getenv("PCD_STATUS_TRACKER_URL", "default_status_tracker_url")}},
                "financial_expense": {"config": {"endpoint": os.getenv("PCD_FINANCIAL_EXPENSE_URL", "default_financial_expense_url")}},
                "upcc_financial_reportingr": {"config": {"endpoint": os.getenv("PCD_UPCC_FINANCIAL_REPORTING_URL", "default_upcc_financial_reporting_url")}},
                "chc_financial_reporting": {"config": {"endpoint": os.getenv("PCD_CHC_FINANCIAL_REPORTING_URL", "default_chc_financial_reporting_url")}},
                "pcn_financial_reporting": {"config": {"endpoint": os.getenv("PCD_PCN_FINANCIAL_REPORTING_URL", "default_pcn_financial_reporting_url")}},
                "nppcc_financial_reporting": {"config": {"endpoint": os.getenv("PCD_NPPCC_FINANCIAL_REPORTING_URL", "default_nppcc_financial_reporting_url")}},
                "fiscal_year_reporting_dates": {"config": {"endpoint": os.getenv("PCD_FISCAL_YEAR_REPORTING_DATES_URL", "default_fiscal_year_reporting_dates_url")}},
                "upcc_primary_care_patient_services": {"config": {"endpoint": os.getenv("PCD_UPCC_PCPS_URL", "default_upcc_pcps_url")}},
                "chc_primary_care_patient_services": {"config": {"endpoint": os.getenv("PCD_CHC_PCPS_URL", "default_chc_pcps_url")}},
                "practitioner_role_mapping": {"config": {"endpoint": os.getenv("PCD_PRACTITIONER_ROLE_MAPPING_URL", "default_practitioner_role_mapping_url")}},
                "provincial_risk_tracking": {"config": {"endpoint": os.getenv("PCD_PROVINCIAL_RISK_TRACKING_URL", "default_provincial_risk_tracking_url")}},
                "decision_log": {"config": {"endpoint": os.getenv("PCD_DECISION_LOG_URL", "default_decision_log_url")}},
                "ha_hierarchy": {"config": {"endpoint": os.getenv("PCD_HA_HIERARCHY_URL", "default_ha_hierarchy_url")}},
                "hr_records": {"config": {"endpoint": os.getenv("PCD_HR_RECORDS_URL", "default_hr_records_url")}},
                "uppc_budget": {"config": {"endpoint": os.getenv("PCD_UPCC_BUDGET_URL", "default_upcc_budget_url")}},
                "chc_budget": {"config": {"endpoint": os.getenv("PCD_CHC_BUDGET_URL", "default_chc_budget_url")}},
                "pcn_budget": {"config": {"endpoint": os.getenv("PCD_PCN_BUDGET_URL", "default_pcn_budget_url")}},
                "nppcc_budget": {"config": {"endpoint": os.getenv("PCD_NPPCC_BUDGET_URL", "default_nppcc_budget_url")}}
            }
        }
    )