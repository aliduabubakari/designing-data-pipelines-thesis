import os
import requests
from dagster import job, op


@op
def check_pcd_sftp_folder():
    # Simulate Kubernetes job using provided template file path from env var
    job_template_file = os.getenv("PCD_EMPTYSFTP_JOB")
    if not job_template_file:
        raise ValueError("Env var PCD_EMPTYSFTP_JOB not set")
    # In real implementation, this would submit a Kubernetes job
    # For this example, we simulate success
    print(f"Running Kubernetes job from template: {job_template_file}")


@op
def check_pcd_shared_folder():
    job_template_file = os.getenv("PCD_EMPTYDIR_JOB")
    if not job_template_file:
        raise ValueError("Env var PCD_EMPTYDIR_JOB not set")
    print(f"Running Kubernetes job from template: {job_template_file}")


@op
def start_pcd_extract_1():
    # Placeholder for unknown mechanism; assume it's a trigger or coordination step
    print("Starting PCD Extract Phase 1")


@op
def start_pcd_extract_2():
    print("Starting PCD Extract Phase 2")


def _http_request_op_factory(name, endpoint_env_var):
    @op(name=name)
    def http_op():
        endpoint = os.getenv(endpoint_env_var)
        if not endpoint:
            raise ValueError(f"Env var {endpoint_env_var} not set for {name}")
        response = requests.get(endpoint)
        response.raise_for_status()
        print(f"Successfully fetched data from {endpoint}")
    return http_op


financial_expense = _http_request_op_factory("financial_expense", "PCD_FINANCIAL_EXPENSE_URL")
upcc_financial_reportingr = _http_request_op_factory("upcc_financial_reportingr", "PCD_UPCC_FINANCIAL_REPORTING_URL")
chc_financial_reporting = _http_request_op_factory("chc_financial_reporting", "PCD_CHC_FINANCIAL_REPORTING_URL")
pcn_financial_reporting = _http_request_op_factory("pcn_financial_reporting", "PCD_PCN_FINANCIAL_REPORTING_URL")
nppcc_financial_reporting = _http_request_op_factory("nppcc_financial_reporting", "PCD_NPPCC_FINANCIAL_REPORTING_URL")
fiscal_year_reporting_dates = _http_request_op_factory("fiscal_year_reporting_dates", "PCD_FISCAL_YEAR_REPORTING_DATES_URL")
upcc_primary_care_patient_services = _http_request_op_factory("upcc_primary_care_patient_services", "PCD_UPCC_PCPS_URL")
chc_primary_care_patient_services = _http_request_op_factory("chc_primary_care_patient_services", "PCD_CHC_PCPS_URL")
practitioner_role_mapping = _http_request_op_factory("practitioner_role_mapping", "PCD_PRACTITIONER_ROLE_MAPPING_URL")
status_tracker = _http_request_op_factory("status_tracker", "PCD_STATUS_TRACKER_URL")
hr_records = _http_request_op_factory("hr_records", "PCD_HR_RECORDS_URL")
provincial_risk_tracking = _http_request_op_factory("provincial_risk_tracking", "PCD_PROVINCIAL_RISK_TRACKING_URL")
decision_log = _http_request_op_factory("decision_log", "PCD_DECISION_LOG_URL")
ha_hierarchy = _http_request_op_factory("ha_hierarchy", "PCD_HA_HIERARCHY_URL")
uppc_budget = _http_request_op_factory("uppc_budget", "PCD_UPCC_BUDGET_URL")
chc_budget = _http_request_op_factory("chc_budget", "PCD_CHC_BUDGET_URL")
pcn_budget = _http_request_op_factory("pcn_budget", "PCD_PCN_BUDGET_URL")
nppcc_budget = _http_request_op_factory("nppcc_budget", "PCD_NPPCC_BUDGET_URL")


@op
def pcd_file_upload():
    job_template_file = os.getenv("PCD_JOB")
    if not job_template_file:
        raise ValueError("Env var PCD_JOB not set")
    print(f"Running Kubernetes job from template: {job_template_file}")


@op
def etl_notification():
    # Simulate email notification
    print("Sending ETL completion notification email")


@job
def pcd_etl():
    # Initial checks
    check1 = check_pcd_sftp_folder()
    check2 = check_pcd_shared_folder(check1)

    # Start phase 1
    phase1 = start_pcd_extract_1(check2)

    # First fan-out: all HTTP requests depend on phase1
    fe = financial_expense(phase1)
    ufr = upcc_financial_reportingr(phase1)
    cfr = chc_financial_reporting(phase1)
    pfr = pcn_financial_reporting(phase1)
    nfr = nppcc_financial_reporting(phase1)
    fyrd = fiscal_year_reporting_dates(phase1)
    upcps = upcc_primary_care_patient_services(phase1)
    chcps = chc_primary_care_patient_services(phase1)
    prm = practitioner_role_mapping(phase1)
    st = status_tracker(phase1)

    # Start phase 2 after all first-phase HTTP requests complete
    phase2 = start_pcd_extract_2(
        fe, ufr, cfr, pfr, nfr, fyrd, upcps, chcps, prm, st
    )

    # Second fan-out: more HTTP requests depend on phase2
    prt = provincial_risk_tracking(phase2)
    dl = decision_log(phase2)
    hah = ha_hierarchy(phase2)
    hrr = hr_records(phase2)
    ub = uppc_budget(phase2)
    cb = chc_budget(phase2)
    pb = pcn_budget(phase2)
    nb = nppcc_budget(phase2)

    # Upload after all second-phase HTTP requests complete
    upload = pcd_file_upload(prt, dl, hah, hrr, ub, cb, pb, nb)

    # Final notification
    etl_notification(upload)


if __name__ == "__main__":
    pcd_etl.execute_in_process()