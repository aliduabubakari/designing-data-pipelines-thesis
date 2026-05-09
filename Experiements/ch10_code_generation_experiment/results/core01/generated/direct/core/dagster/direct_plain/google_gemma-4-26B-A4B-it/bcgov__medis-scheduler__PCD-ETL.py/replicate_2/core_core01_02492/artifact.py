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
    pcd_provincial_risk_tracking_url: str = "http://api/risk_tracking"
    pcd_decision_log_url: str = "http://api/decision_log"
    pcd_ha_hierarchy_url: str = "http://api/ha_hierarchy"
    pcd_upcc_budget_url: str = "http://api/upcc_budget"
    pcd_chc_budget_url: str = "http://api/chc_budget"
    pcd_pcn_budget_url: str = "http://api/pcn_budget"
    pcd_nppcc_budget_url: str = "http://api/nppcc_budget"

@op
def check_pcd_sftp_folder(context: AssetExecutionContext, config: PCDConfig):
    context.log.info(f"Running Kubernetes job with template: {config.pcd_emtysftp_job}")
    return True

@op
def check_pcd_shared_folder(context: AssetExecutionContext, config: PCDConfig):
    context.log.info(f"Running Kubernetes job with template: {config.pcd_emtydir_job}")
    return True

@op
def start_pcd_extract_1(context: AssetExecutionContext):
    context.log.info("Starting first phase of PCD data extraction")
    return "extract_1_complete"

@op
def start_pcd_extract_2(context: AssetExecutionContext):
    context.log.info("Starting second phase of PCD data extraction")
    return "extract_2_complete"

@op
def financial_expense(context: AssetExecutionContext, config: PCDConfig):
    context.log.info(f"Requesting: {config.pcd_financial_expense_url}")
    return {"data": "financial_expense_payload"}

@op
def upcc_financial_reportingr(context: AssetExecutionContext, config: PCDConfig):
    context.log.info(f"Requesting: {config.pcd_upcc_financial_reporting_url}")
    return {"data": "upcc_financial_payload"}

@op
def chc_financial_reporting(context: AssetExecutionContext, config: PCDConfig):
    context.log.info(f"Requesting: {config.pcd_chc_financial_reporting_url}")
    return {"data": "chc_financial_payload"}

@op
def pcn_financial_reporting(context: AssetExecutionContext, config: PCDConfig):
    context.log.info(f"Requesting: {config.pcd_pcn_financial_reporting_url}")
    return {"data": "pcn_financial_payload"}

@op
def nppcc_financial_reporting(context: AssetExecutionContext, config: PCDConfig):
    context.log.info(f"Requesting: {config.pcd_nppcc_financial_reporting_url}")
    return {"data": "nppcc_financial_payload"}

@op
def fiscal_year_reporting_dates(context: AssetExecutionContext, config: PCDConfig):
    context.log.info(f"Requesting: {config.pcd_fiscal_year_reporting_dates_url}")
    return {"data": "fiscal_dates_payload"}

@op
def upcc_primary_care_patient_services(context: AssetExecutionContext, config: PCDConfig):
    context.log.info(f"Requesting: {config.pcd_upcc_pcps_url}")
    return {"data": "upcc_pcps_payload"}

@op
def chc_primary_care_patient_services(context: AssetExecutionContext, config: PCDConfig):
    context.log.info(f"Requesting: {config.pcd_chc_pcps_url}")
    return {"data": "chc_pcps_payload"}

@op
def practitioner_role_mapping(context: AssetExecutionContext, config: PCDConfig):
    context.log.info(f"Requesting: {config.pcd_practitioner_role_mapping_url}")
    return {"data": "practitioner_mapping_payload"}

@op
def status_tracker(context: AssetExecutionContext, config: PCDConfig):
    context.log.info(f"Requesting: {config.pcd_status_tracker_url}")
    return {"data": "status_tracker_payload"}

@op
def hr_records(context: AssetExecutionContext, config: PCDConfig):
    context.log.info(f"Requesting: {config.pcd_hr_records_url}")
    return {"data": "hr_records_payload"}

@op
def provincial_risk_tracking(context: AssetExecutionContext, config: PCDConfig):
    context.log.info(f"Requesting: {config.pcd_provincial_risk_tracking_url}")
    return {"data": "risk_tracking_payload"}

@op
def decision_log(context: AssetExecutionContext, config: PCDConfig):
    context.log.info(f"Requesting: {config.pcd_decision_log_url}")
    return {"data": "decision_log_payload"}

@op
def ha_hierarchy(context: AssetExecutionContext, config: PCDConfig):
    context.log.info(f"Requesting: {config.pcd_ha_hierarchy_url}")
    return {"data": "ha_hierarchy_payload"}

@op
def upcc_budget(context: AssetExecutionContext, config: PCDConfig):
    context.log.info(f"Requesting: {config.pcd_upcc_budget_url}")
    return {"data": "upcc_budget_payload"}

@op
def chc_budget(context: AssetExecutionContext, config: PCDConfig):
    context.log.info(f"Requesting: {config.pcd_chc_budget_url}")
    return {"data": "chc_budget_payload"}

@op
def pcn_budget(context: AssetExecutionContext, config: PCDConfig):
    context.log.info(f"Requesting: {config.pcd_pcn_budget_url}")
    return {"data": "pcn_budget_payload"}

@op
def nppcc_budget(context: AssetExecutionContext, config: PCDConfig):
    context.log.info(f"Requesting: {config.pcd_nppcc_budget_url}")
    return {"data": "nppcc_budget_payload"}

@op
def pcd_file_upload(context: AssetExecutionContext, config: PCDConfig):
    context.log.info(f"Running Kubernetes job for upload with template: {config.pcd_job}")
    return True

@op
def etl_notification(context: AssetExecutionContext):
    context.log.info("Sending ETL completion email notification")
    return True

@job(config=PCDConfig)
def pcd_etl_job():
    # Step 1 & 2: Initial Checks
    sftp_check = check_pcd_sftp_folder()
    shared_check = check_pcd_shared_folder(sftp_check)
    
    # Step 3: Start Extract 1
    extract_1 = start_pcd_extract_1(shared_check)
    
    # Fan-out from Extract 1
    status_data = status_tracker(extract_1)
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
        status_data, fin_exp, upcc_fin, chc_fin, pcn_fin, 
        nppcc_fin, fiscal_dates, upcc_pcps, chc_pcps, prac_map
    )
    
    # Fan-out from Extract 2
    risk_track = provincial_risk_tracking(extract_2)
    dec_log = decision_log(extract_2)
    ha_hier = ha_hierarchy(extract_2)
    hr_rec = hr_records(extract_2)
    upcc_bud = upcc_budget(extract_2)
    chc_bud = chc_budget(extract_2)
    pcn_bud = pcn_budget(extract_2)
    nppcc_bud = nppcc_budget(extract_2)
    
    # Fan-in to Upload
    upload = pcd_file_upload(
        risk_track, dec_log, ha_hier, hr_rec, 
        upcc_bud, chc_bud, pcn_bud, nppcc_bud
    )
    
    # Final Notification
    etl_notification(upload)

if __name__ == "__main__":
    pcd_etl_job.execute_in_process()