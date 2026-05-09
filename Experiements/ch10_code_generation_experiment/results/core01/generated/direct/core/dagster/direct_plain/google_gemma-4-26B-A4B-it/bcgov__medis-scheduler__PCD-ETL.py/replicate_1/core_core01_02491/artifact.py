from dagster import op, job, Config, AssetExecutionContext
import requests
import logging

class PCDConfig(Config):
    pcd_emtysftp_job: str = "sftp_job_template.yaml"
    pcd_emtydir_job: str = "emtydir_job_template.yaml"
    pcd_job: str = "pcd_upload_job_template.yaml"
    pcd_financial_expense_url: str = "http://api/financial_expense"
    pcd_upcc_financial_reporting_url: str = "http://api/upcc_financial"
    pcd_chc_financial_reporting_url: str = "http://api/chc_financial"
    pcd_pcn_financial_reporting_url: str = "http://api/pcn_financial"
    pcd_nppcc_financial_reporting_url: str = "http://api/nppcc_financial"
    pcd_fiscal_year_reporting_dates_url: str = "http://api/fiscal_dates"
    pcd_upcc_pcps_url: str = "http://api/upcc_pcps"
    pcd_chc_pcps_url: str = "http://api/chc_pcps"
    pcd_practitioner_role_mapping_url: str = "http://api/practitioner_mapping"
    pcd_status_tracker_url: str = "http://api/status_tracker"
    pcd_hr_records_url: str = "http://api/hr_records"
    pcd_provincial_risk_tracking_url: str = "http://api/provincial_risk"
    pcd_decision_log_url: str = "http://api/decision_log"
    pcd_ha_hierarchy_url: str = "http://api/ha_hierarchy"
    pcd_upcc_budget_url: str = "http://api/upcc_budget"
    pcd_chc_budget_url: str = "http://api/chc_budget"
    pcd_pcn_budget_url: str = "http://api/pcn_budget"
    pcd_nppcc_budget_url: str = "http://api/nppcc_budget"

@op
def check_pcd_sftp_folder(config: PCDConfig):
    logging.info(f"Running Kubernetes job with template: {config.pcd_emtysftp_job}")
    return True

@op
def check_pcd_shared_folder(config: PCDConfig):
    logging.info(f"Running Kubernetes job with template: {config.pcd_emtydir_job}")
    return True

@op
def start_pcd_extract_1(config: PCDConfig):
    logging.info("Starting first phase of PCD data extraction")
    return "extract_1_complete"

@op
def status_tracker(config: PCDConfig):
    response = requests.get(config.pcd_status_tracker_url)
    return response.status_code

@op
def financial_expense(config: PCDConfig):
    response = requests.get(config.pcd_financial_expense_url)
    return response.status_code

@op
def upcc_financial_reportingr(config: PCDConfig):
    response = requests.get(config.pcd_upcc_financial_reporting_url)
    return response.status_code

@op
def chc_financial_reporting(config: PCDConfig):
    response = requests.get(config.pcd_chc_financial_reporting_url)
    return response.status_code

@op
def pcn_financial_reporting(config: PCDConfig):
    response = requests.get(config.pcd_pcn_financial_reporting_url)
    return response.status_code

@op
def nppcc_financial_reporting(config: PCDConfig):
    response = requests.get(config.pcd_nppcc_financial_reporting_url)
    return response.status_code

@op
def fiscal_year_reporting_dates(config: PCDConfig):
    response = requests.get(config.pcd_fiscal_year_reporting_dates_url)
    return response.status_code

@op
def upcc_primary_care_patient_services(config: PCDConfig):
    response = requests.get(config.pcd_upcc_pcps_url)
    return response.status_code

@op
def chc_primary_care_patient_services(config: PCDConfig):
    response = requests.get(config.pcd_chc_pcps_url)
    return response.status_code

@op
def practitioner_role_mapping(config: PCDConfig):
    response = requests.get(config.pcd_practitioner_role_mapping_url)
    return response.status_code

@op
def start_pcd_extract_2(config: PCDConfig):
    logging.info("Starting second phase of PCD data extraction")
    return "extract_2_complete"

@op
def provincial_risk_tracking(config: PCDConfig):
    response = requests.get(config.pcd_provincial_risk_tracking_url)
    return response.status_code

@op
def decision_log(config: PCDConfig):
    response = requests.get(config.pcd_decision_log_url)
    return response.status_code

@op
def ha_hierarchy(config: PCDConfig):
    response = requests.get(config.pcd_ha_hierarchy_url)
    return response.status_code

@op
def hr_records(config: PCDConfig):
    response = requests.get(config.pcd_hr_records_url)
    return response.status_code

@op
def upcc_budget(config: PCDConfig):
    response = requests.get(config.pcd_upcc_budget_url)
    return response.status_code

@op
def chc_budget(config: PCDConfig):
    response = requests.get(config.pcd_chc_budget_url)
    return response.status_code

@op
def pcn_budget(config: PCDConfig):
    response = requests.get(config.pcd_pcn_budget_url)
    return response.status_code

@op
def nppcc_budget(config: PCDConfig):
    response = requests.get(config.pcd_nppcc_budget_url)
    return response.status_code

@op
def pcd_file_upload(config: PCDConfig):
    logging.info(f"Running Kubernetes job for file upload with template: {config.pcd_job}")
    return "upload_complete"

@op
def etl_notification(config: PCDConfig):
    logging.info("Sending email notification: ETL Pipeline execution finished.")

@job(config_schema=PCDConfig.to_dict())
def pcd_etl_job():
    # Step 1 & 2: Initial Checks
    sftp_check = check_pcd_sftp_folder()
    shared_check = check_pcd_shared_folder(sftp_check)
    
    # Step 3: Start Extract 1
    extract_1 = start_pcd_extract_1(shared_check)
    
    # Fan-out from Extract 1
    status = status_tracker(extract_1)
    fin_exp = financial_expense(extract_1)
    upcc_fin = upcc_financial_reportingr(extract_1)
    chc_fin = chc_financial_reporting(extract_1)
    pcn_fin = pcn_financial_reporting(extract_1)
    nppcc_fin = nppcc_financial_reporting(extract_1)
    fiscal_dates = fiscal_year_reporting_dates(extract_1)
    upcc_pcps = upcc_primary_care_patient_services(extract_1)
    chc_pcps = chc_primary_care_patient_services(extract_1)
    prac_map = practitioner_role_mapping(extract_1)
    
    # Fan-in to Extract 2
    extract_2 = start_pcd_extract_2(
        status, fin_exp, upcc_fin, chc_fin, pcn_fin, nppcc_fin, 
        fiscal_dates, upcc_pcps, chc_pcps, prac_map
    )
    
    # Fan-out from Extract 2
    risk = provincial_risk_tracking(extract_2)
    d_log = decision_log(extract_2)
    ha_h = ha_hierarchy(extract_2)
    hr = hr_records(extract_2)
    upcc_b = upcc_budget(extract_2)
    chc_b = chc_budget(extract_2)
    pcn_b = pcn_budget(extract_2)
    nppcc_b = nppcc_budget(extract_2)
    
    # Fan-in to Upload
    upload = pcd_file_upload(
        risk, d_log, ha_h, hr, upcc_b, chc_b, pcn_b, nppcc_b
    )
    
    # Final Notification
    etl_notification(upload)

if __name__ == "__main__":
    pcd_etl_job.execute_in_process()