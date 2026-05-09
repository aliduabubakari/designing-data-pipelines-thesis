import subprocess
import requests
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

@op
def check_pcd_sftp_folder(config: PCDConfig):
    # Mechanism: container_run (Kubernetes Job)
    subprocess.run(["kubectl", "apply", "-f", config.pcd_emtysftp_job], check=True)
    return True

@op
def check_pcd_shared_folder(config: PCDConfig):
    # Mechanism: container_run (Kubernetes Job)
    subprocess.run(["kubectl", "apply", "-f", config.pcd_emtydir_job], check=True)
    return True

@op
def start_pcd_extract_1():
    # Mechanism: unknown (Trigger/Marker)
    return True

@op
def start_pcd_extract_2():
    # Mechanism: unknown (Trigger/Marker)
    return True

@op
def financial_expense(config: PCDConfig):
    # Mechanism: http_request
    response = requests.get(config.pcd_financial_expense_url)
    response.raise_for_status()
    return response.json()

@op
def upcc_financial_reporting(config: PCDConfig):
    # Mechanism: http_request
    response = requests.get(config.pcd_upcc_financial_reporting_url)
    response.raise_for_status()
    return response.json()

@op
def chc_financial_reporting(config: PCDConfig):
    # Mechanism: http_request
    response = requests.get(config.pcd_chc_financial_reporting_url)
    response.raise_for_status()
    return response.json()

@op
def pcn_financial_reporting(config: PCDConfig):
    # Mechanism: http_request
    response = requests.get(config.pcd_pcn_financial_reporting_url)
    response.raise_for_status()
    return response.json()

@op
def nppcc_financial_reporting(config: PCDConfig):
    # Mechanism: http_request
    response = requests.get(config.pcd_nppcc_financial_reporting_url)
    response.raise_for_status()
    return response.json()

@op
def fiscal_year_reporting_dates(config: PCDConfig):
    # Mechanism: http_request
    response = requests.get(config.pcd_fiscal_year_reporting_dates_url)
    response.raise_for_status()
    return response.json()

@op
def upcc_primary_care_patient_services(config: PCDConfig):
    # Mechanism: http_request
    response = requests.get(config.pcd_upcc_pcps_url)
    response.raise_for_status()
    return response.json()

@op
def chc_primary_care_patient_services(config: PCDConfig):
    # Mechanism: http_request
    response = requests.get(config.pcd_chc_pcps_url)
    response.raise_for_status()
    return response.json()

@op
def practitioner_role_mapping(config: PCDConfig):
    # Mechanism: http_request
    response = requests.get(config.pcd_practitioner_role_mapping_url)
    response.raise_for_status()
    return response.json()

@op
def status_tracker(config: PCDConfig):
    # Mechanism: http_request
    response = requests.get(config.pcd_status_tracker_url)
    response.raise_for_status()
    return response.json()

@op
def hr_records(config: PCDConfig):
    # Mechanism: http_request
    response = requests.get(config.pcd_hr_records_url)
    response.raise_for_status()
    return response.json()

@op
def provincial_risk_tracking(config: PCDConfig):
    # Mechanism: http_request
    response = requests.get(config.pcd_provincial_risk_tracking_url)
    response.raise_for_status()
    return response.json()

@op
def decision_log(config: PCDConfig):
    # Mechanism: http_request
    response = requests.get(config.pcd_decision_log_url)
    response.raise_for_status()
    return response.json()

@op
def ha_hierarchy(config: PCDConfig):
    # Mechanism: http_request
    response = requests.get(config.pcd_ha_hierarchy_url)
    response.raise_for_status()
    return response.json()

@op
def uppc_budget(config: PCDConfig):
    # Mechanism: http_request
    response = requests.get(config.pcd_upcc_budget_url)
    response.raise_for_status()
    return response.json()

@op
def chc_budget(config: PCDConfig):
    # Mechanism: http_request
    response = requests.get(config.pcd_chc_budget_url)
    response.raise_for_status()
    return response.json()

@op
def pcn_budget(config: PCDConfig):
    # Mechanism: http_request
    response = requests.get(config.pcd_pcn_budget_url)
    response.raise_for_status()
    return response.json()

@op
def nppcc_budget(config: PCDConfig):
    # Mechanism: http_request
    response = requests.get(config.pcd_nppcc_budget_url)
    response.raise_for_status()
    return response.json()

@op
def pcd_file_upload(config: PCDConfig):
    # Mechanism: container_run (Kubernetes Job)
    subprocess.run(["kubectl", "apply", "-f", config.pcd_job], check=True)
    return True

@op
def etl_notification():
    # Mechanism: notification
    print("Sending ETL Notification: Pipeline completed successfully.")
    return True

@job
def pcd_etl():
    # Initial Checks
    sftp_check = check_pcd_sftp_folder()
    shared_check = check_pcd_shared_folder()
    shared_check.set_dependencies(sftp_check)
    
    # Phase 1
    extract_1 = start_pcd_extract_1()
    extract_1.set_dependencies(shared_check)
    
    # Fan-out 1
    st = status_tracker()
    fe = financial_expense()
    ufr = upcc_financial_reporting()
    cfr = chc_financial_reporting()
    pfr = pcn_financial_reporting()
    nfr = nppcc_financial_reporting()
    fyrd = fiscal_year_reporting_dates()
    upcc_pcps = upcc_primary_care_patient_services()
    chc_pcps = chc_primary_care_patient_services()
    prm = practitioner_role_mapping()
    
    for op_node in [st, fe, ufr, cfr, pfr, nfr, fyrd, upcc_pcps, chc_pcps, prm]:
        op_node.set_dependencies(extract_1)
        
    # Phase 2
    extract_2 = start_pcd_extract_2()
    extract_2.set_dependencies([st, fe, ufr, cfr, pfr, nfr, fyrd, upcc_pcps, chc_pcps, prm])
    
    # Fan-out 2
    prt = provincial_risk_tracking()
    dl = decision_log()
    hah = ha_hierarchy()
    hr = hr_records()
    ub = uppc_budget()
    cb = chc_budget()
    pb = pcn_budget()
    nb = nppcc_budget()
    
    for op_node in [prt, dl, hah, hr, ub, cb, pb, nb]:
        op_node.set_dependencies(extract_2)
        
    # Fan-in and Finalize
    upload = pcd_file_upload()
    upload.set_dependencies([prt, dl, hah, hr, ub, cb, pb, nb])
    
    notification = etl_notification()
    notification.set_dependencies(upload)

if __name__ == "__main__":
    pcd_etl().execute_in_process()