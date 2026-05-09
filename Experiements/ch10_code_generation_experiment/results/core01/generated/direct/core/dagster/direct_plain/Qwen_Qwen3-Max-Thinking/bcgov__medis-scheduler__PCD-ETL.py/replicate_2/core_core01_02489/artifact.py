from dagster import job, op
import requests


@op
def check_pcd_sftp_folder():
    # Simulate Kubernetes job execution using a placeholder
    # In real use, integrate with Kubernetes resource
    job_template_file = "pcd_emtysftp_job"  # Placeholder for {{var.value.pcd_emtysftp_job}}
    # Simulate success
    return True


@op
def check_pcd_shared_folder():
    # Simulate Kubernetes job execution
    job_template_file = "pcd_emtydir_job"  # Placeholder for {{var.value.pcd_emtydir_job}}
    # Simulate success
    return True


@op
def start_pcd_extract_1():
    # Placeholder for unknown mechanism; assume it triggers downstream HTTP ops
    return True


@op
def financial_expense():
    endpoint = "pcd_financial_expense_url"  # Placeholder for {{var.value.pcd_financial_expense_url}}
    response = requests.get(endpoint)
    response.raise_for_status()
    return response.json()


@op
def upcc_financial_reportingr():
    endpoint = "pcd_upcc_financial_reporting_url"
    response = requests.get(endpoint)
    response.raise_for_status()
    return response.json()


@op
def chc_financial_reporting():
    endpoint = "pcd_chc_financial_reporting_url"
    response = requests.get(endpoint)
    response.raise_for_status()
    return response.json()


@op
def pcn_financial_reporting():
    endpoint = "pcd_pcn_financial_reporting_url"
    response = requests.get(endpoint)
    response.raise_for_status()
    return response.json()


@op
def nppcc_financial_reporting():
    endpoint = "pcd_nppcc_financial_reporting_url"
    response = requests.get(endpoint)
    response.raise_for_status()
    return response.json()


@op
def fiscal_year_reporting_dates():
    endpoint = "pcd_fiscal_year_reporting_dates_url"
    response = requests.get(endpoint)
    response.raise_for_status()
    return response.json()


@op
def upcc_primary_care_patient_services():
    endpoint = "pcd_upcc_pcps_url"
    response = requests.get(endpoint)
    response.raise_for_status()
    return response.json()


@op
def chc_primary_care_patient_services():
    endpoint = "pcd_chc_pcps_url"
    response = requests.get(endpoint)
    response.raise_for_status()
    return response.json()


@op
def practitioner_role_mapping():
    endpoint = "pcd_practitioner_role_mapping_url"
    response = requests.get(endpoint)
    response.raise_for_status()
    return response.json()


@op
def status_tracker():
    endpoint = "pcd_status_tracker_url"
    response = requests.get(endpoint)
    response.raise_for_status()
    return response.json()


@op
def start_pcd_extract_2(
    financial_expense,
    upcc_financial_reportingr,
    chc_financial_reporting,
    pcn_financial_reporting,
    nppcc_financial_reporting,
    fiscal_year_reporting_dates,
    upcc_primary_care_patient_services,
    chc_primary_care_patient_services,
    practitioner_role_mapping,
    status_tracker,
):
    # Placeholder for unknown mechanism; assume it triggers next set of HTTP ops
    return True


@op
def provincial_risk_tracking():
    endpoint = "pcd_provincial_risk_tracking_url"
    response = requests.get(endpoint)
    response.raise_for_status()
    return response.json()


@op
def decision_log():
    endpoint = "pcd_decision_log_url"
    response = requests.get(endpoint)
    response.raise_for_status()
    return response.json()


@op
def ha_hierarchy():
    endpoint = "pcd_ha_hierarchy_url"
    response = requests.get(endpoint)
    response.raise_for_status()
    return response.json()


@op
def hr_records():
    endpoint = "pcd_hr_records_url"
    response = requests.get(endpoint)
    response.raise_for_status()
    return response.json()


@op
def uppc_budget():
    endpoint = "pcd_upcc_budget_url"
    response = requests.get(endpoint)
    response.raise_for_status()
    return response.json()


@op
def chc_budget():
    endpoint = "pcd_chc_budget_url"
    response = requests.get(endpoint)
    response.raise_for_status()
    return response.json()


@op
def pcn_budget():
    endpoint = "pcd_pcn_budget_url"
    response = requests.get(endpoint)
    response.raise_for_status()
    return response.json()


@op
def nppcc_budget():
    endpoint = "pcd_nppcc_budget_url"
    response = requests.get(endpoint)
    response.raise_for_status()
    return response.json()


@op
def pcd_file_upload(
    provincial_risk_tracking,
    decision_log,
    ha_hierarchy,
    hr_records,
    uppc_budget,
    chc_budget,
    pcn_budget,
    nppcc_budget,
):
    # Simulate Kubernetes job execution
    job_template_file = "pcd_job"  # Placeholder for {{var.value.pcd_job}}
    # Simulate success
    return True


@op
def etl_notification(pcd_file_upload):
    # Simulate email notification
    print("ETL pipeline completed successfully. Sending email notification.")
    return True


@job
def pcd_etl():
    # Initial checks
    sftp_check = check_pcd_sftp_folder()
    shared_check = check_pcd_shared_folder(sftp_check)

    # Start first extract phase
    extract1 = start_pcd_extract_1(shared_check)

    # First wave of HTTP requests (all depend on extract1)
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

    # Start second extract phase (depends on all first wave)
    extract2 = start_pcd_extract_2(
        financial_expense=fe,
        upcc_financial_reportingr=ufr,
        chc_financial_reporting=cfr,
        pcn_financial_reporting=pfr,
        nppcc_financial_reporting=nfr,
        fiscal_year_reporting_dates=fyrd,
        upcc_primary_care_patient_services=upcps,
        chc_primary_care_patient_services=chcps,
        practitioner_role_mapping=prm,
        status_tracker=st,
    )

    # Second wave of HTTP requests (all depend on extract2)
    prt = provincial_risk_tracking(extract2)
    dl = decision_log(extract2)
    hh = ha_hierarchy(extract2)
    hr = hr_records(extract2)
    ub = uppc_budget(extract2)
    cb = chc_budget(extract2)
    pb = pcn_budget(extract2)
    nb = nppcc_budget(extract2)

    # File upload depends on all second wave
    upload = pcd_file_upload(
        provincial_risk_tracking=prt,
        decision_log=dl,
        ha_hierarchy=hh,
        hr_records=hr,
        uppc_budget=ub,
        chc_budget=cb,
        pcn_budget=pb,
        nppcc_budget=nb,
    )

    # Final notification
    etl_notification(upload)


if __name__ == "__main__":
    pcd_etl.execute_in_process()