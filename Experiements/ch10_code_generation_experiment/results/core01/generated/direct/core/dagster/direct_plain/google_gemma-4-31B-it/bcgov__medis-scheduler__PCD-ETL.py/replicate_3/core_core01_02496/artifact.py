import subprocess
import requests
import logging
from dagster import op, job, Config

class PCDConfig(Config):
    pcd_emtysftp_job: str = "pcd_emtysftp_job_template.yaml"
    pcd_emtydir_job: str = "pcd_emtydir_job_template.yaml"
    pcd_job: str = "pcd_job_template.yaml"
    pcd_financial_expense_url: str = "https://api.pcd.gov/financial_expense"
    pcd_upcc_financial_reporting_url: str = "https://api.pcd.gov/upcc_financial"
    pcd_chc_financial_reporting_url: str = "https://api.pcd.gov/chc_financial"
    pcd_pcn_financial_reporting_url: str = "https://api.pcd.gov/pcn_financial"
    pcd_nppcc_financial_reporting_url: str = "https://api.pcd.gov/nppcc_financial"
    pcd_fiscal_year_reporting_dates_url: str = "https://api.pcd.gov/fiscal_dates"
    pcd_upcc_pcps_url: str = "https://api.pcd.gov/upcc_pcps"
    pcd_chc_pcps_url: str = "https://api.pcd.gov/chc_pcps"
    pcd_practitioner_role_mapping_url: str = "https://api.pcd.gov/practitioner_mapping"
    pcd_status_tracker_url: str = "https://api.pcd.gov/status_tracker"
    pcd_hr_records_url: str = "https://api.pcd.gov/hr_records"
    pcd_provincial_risk_tracking_url: str = "https://api.pcd.gov/risk_tracking"
    pcd_decision_log_url: str = "https://api.pcd.gov/decision_log"
    pcd_ha_hierarchy_url: str = "https://api.pcd.gov/ha_hierarchy"
    pcd_upcc_budget_url: str = "https://api.pcd.gov/upcc_budget"
    pcd_chc_budget_url: str = "https://api.pcd.gov/chc_budget"
    pcd_pcn_budget_url: str = "https://api.pcd.gov/pcn_budget"
    pcd_nppcc_budget_url: str = "https://api.pcd.gov/nppcc_budget"

def run_k8s_job(template_file: str):
    logging.info(f"Executing Kubernetes job using template: {template_file}")
    # Mocking the shell command to trigger a K8s job
    subprocess.run(["echo", "kubectl", "apply", "-f", template_file], check=True)

def make_http_request(url: str):
    logging.info(f"Requesting data from: {url}")
    # In a real scenario, we would use requests.get(url)
    # response = requests.get(url, timeout=30)
    # response.raise_for_status()
    return f"Data from {url}"

@op
def check_pcd_sftp_folder(config: PCDConfig):
    run_k8s_job(config.pcd_emtysftp_job)

@op
def check_pcd_shared_folder(config: PCDConfig):
    run_k8s_job(config.pcd_emtydir_job)

@op
def start_pcd_extract_1():
    logging.info("Starting PCD Extract Phase 1")

@op
def financial_expense(config: PCDConfig):
    return make_http_request(config.pcd_financial_expense_url)

@op
def upcc_financial_reporting(config: PCDConfig):
    return make_http_request(config.pcd_upcc_financial_reporting_url)

@op
def chc_financial_reporting(config: PCDConfig):
    return make_http_request(config.pcd_chc_financial_reporting_url)

@op
def pcn_financial_reporting(config: PCDConfig):
    return make_http_request(config.pcd_pcn_financial_reporting_url)

@op
def nppcc_financial_reporting(config: PCDConfig):
    return make_http_request(config.pcd_nppcc_financial_reporting_url)

@op
def fiscal_year_reporting_dates(config: PCDConfig):
    return make_http_request(config.pcd_fiscal_year_reporting_dates_url)

@op
def upcc_primary_care_patient_services(config: PCDConfig):
    return make_http_request(config.pcd_upcc_pcps_url)

@op
def chc_primary_care_patient_services(config: PCDConfig):
    return make_http_request(config.pcd_chc_pcps_url)

@op
def practitioner_role_mapping(config: PCDConfig):
    return make_http_request(config.pcd_practitioner_role_mapping_url)

@op
def status_tracker(config: PCDConfig):
    return make_http_request(config.pcd_status_tracker_url)

@op
def start_pcd_extract_2():
    logging.info("Starting PCD Extract Phase 2")

@op
def hr_records(config: PCDConfig):
    return make_http_request(config.pcd_hr_records_url)

@op
def provincial_risk_tracking(config: PCDConfig):
    return make_http_request(config.pcd_provincial_risk_tracking_url)

@op
def decision_log(config: PCDConfig):
    return make_http_request(config.pcd_decision_log_url)

@op
def ha_hierarchy(config: PCDConfig):
    return make_http_request(config.pcd_ha_hierarchy_url)

@op
def uppc_budget(config: PCDConfig):
    return make_http_request(config.pcd_upcc_budget_url)

@op
def chc_budget(config: PCDConfig):
    return make_http_request(config.pcd_chc_budget_url)

@op
def pcn_budget(config: PCDConfig):
    return make_http_request(config.pcd_pcn_budget_url)

@op
def nppcc_budget(config: PCDConfig):
    return make_http_request(config.pcd_nppcc_budget_url)

@op
def pcd_file_upload(config: PCDConfig):
    run_k8s_job(config.pcd_job)

@op
def etl_notification():
    logging.info("Sending ETL Notification: Pipeline completed successfully.")

@job
def pcd_etl():
    # Initial Checks
    sftp = check_pcd_sftp_folder()
    shared = check_pcd_shared_folder()
    shared.set_upstream(sftp)
    
    # Phase 1
    extract_1 = start_pcd_extract_1()
    extract_1.set_upstream(shared)
    
    # Fan out Phase 1
    f_exp = financial_expense()
    u_fin = upcc_financial_reporting()
    c_fin = chc_financial_reporting()
    p_fin = pcn_financial_reporting()
    n_fin = nppcc_financial_reporting()
    f_dates = fiscal_year_reporting_dates()
    u_pcps = upcc_primary_care_patient_services()
    c_pcps = chc_primary_care_patient_services()
    p_role = practitioner_role_mapping()
    s_track = status_tracker()
    
    phase1_ops = [f_exp, u_fin, c_fin, p_fin, n_fin, f_dates, u_pcps, c_pcps, p_role, s_track]
    for op_node in phase1_ops:
        op_node.set_upstream(extract_1)
        
    # Phase 2
    extract_2 = start_pcd_extract_2()
    for op_node in phase1_ops:
        extract_2.set_upstream(op_node)
        
    # Fan out Phase 2
    p_risk = provincial_risk_tracking()
    d_log = decision_log()
    h_hier = ha_hierarchy()
    h_rec = hr_records()
    u_bud = uppc_budget()
    c_bud = chc_budget()
    p_bud = pcn_budget()
    n_bud = nppcc_budget()
    
    phase2_ops = [p_risk, d_log, h_hier, h_rec, u_bud, c_bud, p_bud, n_bud]
    for op_node in phase2_ops:
        op_node.set_upstream(extract_2)
        
    # Fan in to Upload
    upload = pcd_file_upload()
    for op_node in phase2_ops:
        upload.set_upstream(op_node)
        
    # Final Notification
    notify = etl_notification()
    notify.set_upstream(upload)

if __name__ == "__main__":
    pcd_etl().execute_in_process()