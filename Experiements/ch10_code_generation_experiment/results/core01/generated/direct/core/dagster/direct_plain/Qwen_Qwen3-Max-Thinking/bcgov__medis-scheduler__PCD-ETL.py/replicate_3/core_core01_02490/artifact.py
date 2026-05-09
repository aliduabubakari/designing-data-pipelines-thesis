import requests
from dagster import job, op


@op
def check_pcd_sftp_folder():
    # Simulate Kubernetes job execution for checking SFTP folder
    # In real use, this would use a Kubernetes client to launch a job from a template
    pass


@op
def check_pcd_shared_folder():
    # Simulate Kubernetes job execution for checking shared folder
    pass


@op
def start_pcd_extract_1():
    # Placeholder for starting first phase of extraction
    # Actual implementation may involve triggering multiple HTTP requests or other actions
    pass


@op
def financial_expense():
    # endpoint = {{var.value.pcd_financial_expense_url}}
    # For demo, we'll use a placeholder URL
    response = requests.get("https://example.com/pcd_financial_expense")
    response.raise_for_status()


@op
def upcc_financial_reportingr():
    response = requests.get("https://example.com/pcd_upcc_financial_reporting")
    response.raise_for_status()


@op
def chc_financial_reporting():
    response = requests.get("https://example.com/pcd_chc_financial_reporting")
    response.raise_for_status()


@op
def pcn_financial_reporting():
    response = requests.get("https://example.com/pcd_pcn_financial_reporting")
    response.raise_for_status()


@op
def nppcc_financial_reporting():
    response = requests.get("https://example.com/pcd_nppcc_financial_reporting")
    response.raise_for_status()


@op
def fiscal_year_reporting_dates():
    response = requests.get("https://example.com/pcd_fiscal_year_reporting_dates")
    response.raise_for_status()


@op
def upcc_primary_care_patient_services():
    response = requests.get("https://example.com/pcd_upcc_pcps")
    response.raise_for_status()


@op
def chc_primary_care_patient_services():
    response = requests.get("https://example.com/pcd_chc_pcps")
    response.raise_for_status()


@op
def practitioner_role_mapping():
    response = requests.get("https://example.com/pcd_practitioner_role_mapping")
    response.raise_for_status()


@op
def status_tracker():
    response = requests.get("https://example.com/pcd_status_tracker")
    response.raise_for_status()


@op
def start_pcd_extract_2():
    # Placeholder for starting second phase of extraction
    pass


@op
def provincial_risk_tracking():
    response = requests.get("https://example.com/pcd_provincial_risk_tracking")
    response.raise_for_status()


@op
def decision_log():
    response = requests.get("https://example.com/pcd_decision_log")
    response.raise_for_status()


@op
def ha_hierarchy():
    response = requests.get("https://example.com/pcd_ha_hierarchy")
    response.raise_for_status()


@op
def hr_records():
    response = requests.get("https://example.com/pcd_hr_records")
    response.raise_for_status()


@op
def uppc_budget():
    response = requests.get("https://example.com/pcd_upcc_budget")
    response.raise_for_status()


@op
def chc_budget():
    response = requests.get("https://example.com/pcd_chc_budget")
    response.raise_for_status()


@op
def pcn_budget():
    response = requests.get("https://example.com/pcd_pcn_budget")
    response.raise_for_status()


@op
def nppcc_budget():
    response = requests.get("https://example.com/pcd_nppcc_budget")
    response.raise_for_status()


@op
def pcd_file_upload():
    # Simulate Kubernetes job for file upload and processing
    pass


@op
def etl_notification():
    # Simulate sending email notification
    print("ETL pipeline completed. Sending notification...")


@job
def pcd_etl():
    # First checks
    check_shared = check_pcd_shared_folder(check_pcd_sftp_folder())

    # Start first extraction phase
    extract1 = start_pcd_extract_1(check_shared)

    # First batch of HTTP requests (all depend on extract1)
    fe = financial_expense(extract1)
    ufr = upcc_financial_reportingr(extract1)
    cfr = chc_financial_reporting(extract1)
    pfr = pcn_financial_reporting(extract1)
    nfr = nppcc_financial_reporting(extract1)
    fyrd = fiscal_year_reporting_dates(extract1)
    upcps = upcc_primary_care_patient_services(extract1)
    chcps = chc_primary_care_patient_services(extract1)
    prm = practitioner_role_mapping(extract1)
    st = status_tracker(extract1)

    # Start second extraction phase (depends on all first batch)
    extract2 = start_pcd_extract_2(
        fe, ufr, cfr, pfr, nfr, fyrd, upcps, chcps, prm, st
    )

    # Second batch of HTTP requests (all depend on extract2)
    prt = provincial_risk_tracking(extract2)
    dl = decision_log(extract2)
    hh = ha_hierarchy(extract2)
    hr = hr_records(extract2)
    ub = uppc_budget(extract2)
    cb = chc_budget(extract2)
    pb = pcn_budget(extract2)
    nb = nppcc_budget(extract2)

    # File upload depends on all second batch
    upload = pcd_file_upload(prt, dl, hh, hr, ub, cb, pb, nb)

    # Final notification
    etl_notification(upload)


if __name__ == "__main__":
    pcd_etl.execute_in_process()