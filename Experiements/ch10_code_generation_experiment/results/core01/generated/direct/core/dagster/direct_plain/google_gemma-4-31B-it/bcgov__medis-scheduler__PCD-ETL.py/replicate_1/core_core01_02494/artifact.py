import subprocess
import requests
from dagster import op, job, Config

class PCDConfig(Config):
    pcd_emtysftp_job: str = "pcd_emtysftp_job_template.yaml"
    pcd_emtydir_job: str = "pcd_emtydir_job_template.yaml"
    pcd_job: str = "pcd_job_template.yaml"
    pcd_financial_expense_url: str = "http://api.pcd/financial_expense"
    pcd_upcc_financial_reporting_url: str = "http://api.pcd/upcc_financial_reporting"
    pcd_chc_financial_reporting_url: str = "http://api.pcd/chc_financial_reporting"
    pcd_pcn_financial_reporting_url: str = "http://api.pcd/pcn_financial_reporting"
    pcd_nppcc_financial_reporting_url: str = "http://api.pcd/nppcc_financial_reporting"
    pcd_fiscal_year_reporting_dates_url: str = "http://api.pcd/fiscal_year_reporting_dates"
    pcd_upcc_pcps_url: str = "http://api.pcd/upcc_pcps"
    pcd_chc_pcps_url: str = "http://api.pcd/chc_pcps"
    pcd_practitioner_role_mapping_url: str = "http://api.pcd/practitioner_role_mapping"
    pcd_status_tracker_url: str = "http://api.pcd/status_tracker"
    pcd_hr_records_url: str = "http://api.pcd/hr_records"
    pcd_provincial_risk_tracking_url: str = "http://api.pcd/provincial_risk_tracking"
    pcd_decision_log_url: str = "http://api.pcd/decision_log"
    pcd_ha_hierarchy_url: str = "http://api.pcd/ha_hierarchy"
    pcd_upcc_budget_url: str = "http://api.pcd/upcc_budget"
    pcd_chc_budget_url: str = "http://api.pcd/chc_budget"
    pcd_pcn_budget_url: str = "http://api.pcd/pcn_budget"
    pcd_nppcc_budget_url: str = "http://api.pcd/nppcc_budget"

def run_k8s_job(template: str):
    # Mechanism: container_run / kubernetes_job
    # Simulating k8s job trigger via shell command
    subprocess.run(["echo", f"Executing K8s job with template {template}"], check=True)

def make_http_request(url: str):
    # Mechanism: http_request
    # In a real scenario, this would use requests.get(url)
    print(f"Requesting data from {url}")
    return {"status": "success", "url": url}

@op
def check_pcd_sftp_folder(config: PCDConfig):
    run_k8s_job(config.pcd_emtysftp_job)
    return True

@op
def check_pcd_shared_folder(config: PCDConfig, sftp_ok: bool):
    run_k8s_job(config.pcd_emtydir_job)
    return True

@op
def start_pcd_extract_1(shared_ok: bool):
    print("Starting PCD Extract Phase 1")
    return True

@op
def status_tracker(config: PCDConfig, start1: bool):
    return make_http_request(config.pcd_status_tracker_url)

@op
def financial_expense(config: PCDConfig, start1: bool):
    return make_http_request(config.pcd_financial_expense_url)

@op
def upcc_financial_reporting(config: PCDConfig, start1: bool):
    return make_http_request(config.pcd_upcc_financial_reporting_url)

@op
def chc_financial_reporting(config: PCDConfig, start1: bool):
    return make_http_request(config.pcd_chc_financial_reporting_url)

@op
def pcn_financial_reporting(config: PCDConfig, start1: bool):
    return make_http_request(config.pcd_pcn_financial_reporting_url)

@op
def nppcc_financial_reporting(config: PCDConfig, start1: bool):
    return make_http_request(config.pcd_nppcc_financial_reporting_url)

@op
def fiscal_year_reporting_dates(config: PCDConfig, start1: bool):
    return make_http_request(config.pcd_fiscal_year_reporting_dates_url)

@op
def upcc_primary_care_patient_services(config: PCDConfig, start1: bool):
    return make_http_request(config.pcd_upcc_pcps_url)

@op
def chc_primary_care_patient_services(config: PCDConfig, start1: bool):
    return make_http_request(config.pcd_chc_pcps_url)

@op
def practitioner_role_mapping(config: PCDConfig, start1: bool):
    return make_http_request(config.pcd_practitioner_role_mapping_url)

@op
def start_pcd_extract_2(
    status: dict, fin_exp: dict, upcc_fin: dict, chc_fin: dict, 
    pcn_fin: dict, nppcc_fin: dict, fy_dates: dict, upcc_pcps: dict, 
    chc_pcps: dict, prac_role: dict
):
    print("Starting PCD Extract Phase 2")
    return True

@op
def provincial_risk_tracking(config: PCDConfig, start2: bool):
    return make_http_request(config.pcd_provincial_risk_tracking_url)

@op
def decision_log(config: PCDConfig, start2: bool):
    return make_http_request(config.pcd_decision_log_url)

@op
def ha_hierarchy(config: PCDConfig, start2: bool):
    return make_http_request(config.pcd_ha_hierarchy_url)

@op
def hr_records(config: PCDConfig, start2: bool):
    return make_http_request(config.pcd_hr_records_url)

@op
def uppc_budget(config: PCDConfig, start2: bool):
    return make_http_request(config.pcd_upcc_budget_url)

@op
def chc_budget(config: PCDConfig, start2: bool):
    return make_http_request(config.pcd_chc_budget_url)

@op
def pcn_budget(config: PCDConfig, start2: bool):
    return make_http_request(config.pcd_pcn_budget_url)

@op
def nppcc_budget(config: PCDConfig, start2: bool):
    return make_http_request(config.pcd_nppcc_budget_url)

@op
def pcd_file_upload(
    config: PCDConfig, 
    risk: dict, dec: dict, ha: dict, hr: dict, 
    up_bud: dict, ch_bud: dict, pc_bud: dict, np_bud: dict
):
    run_k8s_job(config.pcd_job)
    return True

@op
def etl_notification(upload_ok: bool):
    # Mechanism: notification
    print(f"Sending ETL Notification. Success: {upload_ok}")
    return True

@job
def pcd_etl():
    # Phase 1: Checks
    sftp_ok = check_pcd_sftp_folder()
    shared_ok = check_pcd_shared_folder(sftp_ok)
    
    # Phase 2: Extract 1 Fan-out
    start1 = start_pcd_extract_1(shared_ok)
    
    status = status_tracker(start1)
    fin_exp = financial_expense(start1)
    upcc_fin = upcc_financial_reporting(start1)
    chc_fin = chc_financial_reporting(start1)
    pcn_fin = pcn_financial_reporting(start1)
    nppcc_fin = nppcc_financial_reporting(start1)
    fy_dates = fiscal_year_reporting_dates(start1)
    upcc_pcps = upcc_primary_care_patient_services(start1)
    chc_pcps = chc_primary_care_patient_services(start1)
    prac_role = practitioner_role_mapping(start1)
    
    # Phase 3: Extract 2 Fan-out
    start2 = start_pcd_extract_2(
        status, fin_exp, upcc_fin, chc_fin, 
        pcn_fin, nppcc_fin, fy_dates, upcc_pcps, 
        chc_pcps, prac_role
    )
    
    risk = provincial_risk_tracking(start2)
    dec = decision_log(start2)
    ha = ha_hierarchy(start2)
    hr = hr_records(start2)
    up_bud = uppc_budget(start2)
    ch_bud = chc_budget(start2)
    pc_bud = pcn_budget(start2)
    np_bud = nppcc_budget(start2)
    
    # Phase 4: Upload and Notify
    upload_ok = pcd_file_upload(risk, dec, ha, hr, up_bud, ch_bud, pc_bud, np_bud)
    etl_notification(upload_ok)

if __name__ == "__main__":
    pcd_etl().execute_in_process()