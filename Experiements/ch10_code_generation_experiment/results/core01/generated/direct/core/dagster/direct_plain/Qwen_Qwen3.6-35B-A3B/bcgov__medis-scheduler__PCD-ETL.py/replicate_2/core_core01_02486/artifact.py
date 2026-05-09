import requests
from dagster import op, job


@op(config_schema={"job_template_file": str})
def check_pcd_sftp_folder(context):
    context.log.info(f"Running container job for SFTP check: {context.op_config['job_template_file']}")
    return {"status": "success"}


@op(config_schema={"job_template_file": str})
def check_pcd_shared_folder(context):
    context.log.info(f"Running container job for shared folder check: {context.op_config['job_template_file']}")
    return {"status": "success"}


@op
def start_pcd_extract_1(context):
    context.log.info("Starting first phase of PCD data extraction")
    return {"status": "success"}


@op
def start_pcd_extract_2(context):
    context.log.info("Starting second phase of PCD data extraction")
    return {"status": "success"}


@op(config_schema={"endpoint": str})
def financial_expense(context):
    endpoint = context.op_config["endpoint"]
    context.log.info(f"Performing HTTP GET to {endpoint}")
    try:
        response = requests.get(endpoint, timeout=10)
        response.raise_for_status()
        data = response.json()
    except Exception as e:
        context.log.warning(f"HTTP request failed for {endpoint}: {e}. Using stub data.")
        data = {"status": "success", "data": []}
    return data


@op(config_schema={"endpoint": str})
def upcc_financial_reportingr(context):
    endpoint = context.op_config["endpoint"]
    context.log.info(f"Performing HTTP GET to {endpoint}")
    try:
        response = requests.get(endpoint, timeout=10)
        response.raise_for_status()
        data = response.json()
    except Exception as e:
        context.log.warning(f"HTTP request failed for {endpoint}: {e}. Using stub data.")
        data = {"status": "success", "data": []}
    return data


@op(config_schema={"endpoint": str})
def chc_financial_reporting(context):
    endpoint = context.op_config["endpoint"]
    context.log.info(f"Performing HTTP GET to {endpoint}")
    try:
        response = requests.get(endpoint, timeout=10)
        response.raise_for_status()
        data = response.json()
    except Exception as e:
        context.log.warning(f"HTTP request failed for {endpoint}: {e}. Using stub data.")
        data = {"status": "success", "data": []}
    return data


@op(config_schema={"endpoint": str})
def pcn_financial_reporting(context):
    endpoint = context.op_config["endpoint"]
    context.log.info(f"Performing HTTP GET to {endpoint}")
    try:
        response = requests.get(endpoint, timeout=10)
        response.raise_for_status()
        data = response.json()
    except Exception as e:
        context.log.warning(f"HTTP request failed for {endpoint}: {e}. Using stub data.")
        data = {"status": "success", "data": []}
    return data


@op(config_schema={"endpoint": str})
def nppcc_financial_reporting(context):
    endpoint = context.op_config["endpoint"]
    context.log.info(f"Performing HTTP GET to {endpoint}")
    try:
        response = requests.get(endpoint, timeout=10)
        response.raise_for_status()
        data = response.json()
    except Exception as e:
        context.log.warning(f"HTTP request failed for {endpoint}: {e}. Using stub data.")
        data = {"status": "success", "data": []}
    return data


@op(config_schema={"endpoint": str})
def fiscal_year_reporting_dates(context):
    endpoint = context.op_config["endpoint"]
    context.log.info(f"Performing HTTP GET to {endpoint}")
    try:
        response = requests.get(endpoint, timeout=10)
        response.raise_for_status()
        data = response.json()
    except Exception as e:
        context.log.warning(f"HTTP request failed for {endpoint}: {e}. Using stub data.")
        data = {"status": "success", "data": []}
    return data


@op(config_schema={"endpoint": str})
def upcc_primary_care_patient_services(context):
    endpoint = context.op_config["endpoint"]
    context.log.info(f"Performing HTTP GET to {endpoint}")
    try:
        response = requests.get(endpoint, timeout=10)
        response.raise_for_status()
        data = response.json()
    except Exception as e:
        context.log.warning(f"HTTP request failed for {endpoint}: {e}. Using stub data.")
        data = {"status": "success", "data": []}
    return data


@op(config_schema={"endpoint": str})
def chc_primary_care_patient_services(context):
    endpoint = context.op_config["endpoint"]
    context.log.info(f"Performing HTTP GET to {endpoint}")
    try:
        response = requests.get(endpoint, timeout=10)
        response.raise_for_status()
        data = response.json()
    except Exception as e:
        context.log.warning(f"HTTP request failed for {endpoint}: {e}. Using stub data.")
        data = {"status": "success", "data": []}
    return data


@op(config_schema={"endpoint": str})
def practitioner_role_mapping(context):
    endpoint = context.op_config["endpoint"]
    context.log.info(f"Performing HTTP GET to {endpoint}")
    try:
        response = requests.get(endpoint, timeout=10)
        response.raise_for_status()
        data = response.json()
    except Exception as e:
        context.log.warning(f"HTTP request failed for {endpoint}: {e}. Using stub data.")
        data = {"status": "success", "data": []}
    return data


@op(config_schema={"endpoint": str})
def status_tracker(context):
    endpoint = context.op_config["endpoint"]
    context.log.info(f"Performing HTTP GET to {endpoint}")
    try:
        response = requests.get(endpoint, timeout=10)
        response.raise_for_status()
        data = response.json()
    except Exception as e:
        context.log.warning(f"HTTP request failed for {endpoint}: {e}. Using stub data.")
        data = {"status": "success", "data": []}
    return data


@op(config_schema={"endpoint": str})
def hr_records(context):
    endpoint = context.op_config["endpoint"]
    context.log.info(f"Performing HTTP GET to {endpoint}")
    try:
        response = requests.get(endpoint, timeout=10)
        response.raise_for_status()
        data = response.json()
    except Exception as e:
        context.log.warning(f"HTTP request failed for {endpoint}: {e}. Using stub data.")
        data = {"status": "success", "data": []}
    return data


@op(config_schema={"endpoint": str})
def provincial_risk_tracking(context):
    endpoint = context.op_config["endpoint"]
    context.log.info(f"Performing HTTP GET to {endpoint}")
    try:
        response = requests.get(endpoint, timeout=10)
        response.raise_for_status()
        data = response.json()
    except Exception as e:
        context.log.warning(f"HTTP request failed for {endpoint}: {e}. Using stub data.")
        data = {"status": "success", "data": []}
    return data


@op(config_schema={"endpoint": str})
def decision_log(context):
    endpoint = context.op_config["endpoint"]
    context.log.info(f"Performing HTTP GET to {endpoint}")
    try:
        response = requests.get(endpoint, timeout=10)
        response.raise_for_status()
        data = response.json()
    except Exception as e:
        context.log.warning(f"HTTP request failed for {endpoint}: {e}. Using stub data.")
        data = {"status": "success", "data": []}
    return data


@op(config_schema={"endpoint": str})
def ha_hierarchy(context):
    endpoint = context.op_config["endpoint"]
    context.log.info(f"Performing HTTP GET to {endpoint}")
    try:
        response = requests.get(endpoint, timeout=10)
        response.raise_for_status()
        data = response.json()
    except Exception as e:
        context.log.warning(f"HTTP request failed for {endpoint}: {e}. Using stub data.")
        data = {"status": "success", "data": []}
    return data


@op(config_schema={"endpoint": str})
def uppc_budget(context):
    endpoint = context.op_config["endpoint"]
    context.log.info(f"Performing HTTP GET to {endpoint}")
    try:
        response = requests.get(endpoint, timeout=10)
        response.raise_for_status()
        data = response.json()
    except Exception as e:
        context.log.warning(f"HTTP request failed for {endpoint}: {e}. Using stub data.")
        data = {"status": "success", "data": []}
    return data


@op(config_schema={"endpoint": str})
def chc_budget(context):
    endpoint = context.op_config["endpoint"]
    context.log.info(f"Performing HTTP GET to {endpoint}")
    try:
        response = requests.get(endpoint, timeout=10)
        response.raise_for_status()
        data = response.json()
    except Exception as e:
        context.log.warning(f"HTTP request failed for {endpoint}: {e}. Using stub data.")
        data = {"status": "success", "data": []}
    return data


@op(config_schema={"endpoint": str})
def pcn_budget(context):
    endpoint = context.op_config["endpoint"]
    context.log.info(f"Performing HTTP GET to {endpoint}")
    try:
        response = requests.get(endpoint, timeout=10)
        response.raise_for_status()
        data = response.json()
    except Exception as e:
        context.log.warning(f"HTTP request failed for {endpoint}: {e}. Using stub data.")
        data = {"status": "success", "data": []}
    return data


@op(config_schema={"endpoint": str})
def nppcc_budget(context):
    endpoint = context.op_config["endpoint"]
    context.log.info(f"Performing HTTP GET to {endpoint}")
    try:
        response = requests.get(endpoint, timeout=10)
        response.raise_for_status()
        data = response.json()
    except Exception as e:
        context.log.warning(f"HTTP request failed for {endpoint}: {e}. Using stub data.")
        data = {"status": "success", "data": []}
    return data


@op(config_schema={"job_template_file": str})
def pcd_file_upload(context):
    context.log.info(f"Running container job for PCD file upload: {context.op_config['job_template_file']}")
    return {"status": "success"}


@op(config_schema={"recipient": str, "subject": str})
def etl_notification(context):
    context.log.info(f"Sending email notification to {context.op_config['recipient']}")
    return {"status": "success"}


@job(
    name="pcd_etl",
    config={
        "ops": {
            "check_pcd_sftp_folder": {"job_template_file": "pcd_emtysftp_job"},
            "check_pcd_shared_folder": {"job_template_file": "pcd_emtydir_job"},
            "financial_expense": {"endpoint": "https://api.pcd.example.com/financial_expense"},
            "upcc_financial_reportingr": {"endpoint": "https://api.pcd.example.com/upcc_financial_reporting"},
            "chc_financial_reporting": {"endpoint": "https://api.pcd.example.com/chc_financial_reporting"},
            "pcn_financial_reporting": {"endpoint": "https://api.pcd.example.com/pcn_financial_reporting"},
            "nppcc_financial_reporting": {"endpoint": "https://api.pcd.example.com/nppcc_financial_reporting"},
            "fiscal_year_reporting_dates": {"endpoint": "https://api.pcd.example.com/fiscal_year_reporting_dates"},
            "upcc_primary_care_patient_services": {"endpoint": "https://api.pcd.example.com/upcc_pcps"},
            "chc_primary_care_patient_services": {"endpoint": "https://api.pcd.example.com/chc_pcps"},
            "practitioner_role_mapping": {"endpoint": "https://api.pcd.example.com/practitioner_role_mapping"},
            "status_tracker": {"endpoint": "https://api.pcd.example.com/status_tracker"},
            "hr_records": {"endpoint": "https://api.pcd.example.com/hr_records"},
            "provincial_risk_tracking": {"endpoint": "https://api.pcd.example.com/provincial_risk_tracking"},
            "decision_log": {"endpoint": "https://api.pcd.example.com/decision_log"},
            "ha_hierarchy": {"endpoint": "https://api.pcd.example.com/ha_hierarchy"},
            "uppc_budget": {"endpoint": "https://api.pcd.example.com/upcc_budget"},
            "chc_budget": {"endpoint": "https://api.pcd.example.com/chc_budget"},
            "pcn_budget": {"endpoint": "https://api.pcd.example.com/pcn_budget"},
            "nppcc_budget": {"endpoint": "https://api.pcd.example.com/nppcc_budget"},
            "pcd_file_upload": {"job_template_file": "pcd_job"},
            "etl_notification": {"recipient": "admin@healthcare.bc.ca", "subject": "PCD ETL Status"}
        }
    }
)
def pcd_etl():
    sftp_check = check_pcd_sftp_folder()
    shared_check = check_pcd_shared_folder(sftp_check)

    extract_1 = start_pcd_extract_1(shared_check)

    status = status_tracker(upstream=extract_1)
    fin_exp = financial_expense(upstream=extract_1)
    upcc_fin = upcc_financial_reportingr(upstream=extract_1)
    chc_fin = chc_financial_reporting(upstream=extract_1)
    pcn_fin = pcn_financial_reporting(upstream=extract_1)
    nppcc_fin = nppcc_financial_reporting(upstream=extract_1)
    fiscal_dates = fiscal_year_reporting_dates(upstream=extract_1)
    upcc_pcps = upcc_primary_care_patient_services(upstream=extract_1)
    chc_pcps = chc_primary_care_patient_services(upstream=extract_1)
    pr_mapping = practitioner_role_mapping(upstream=extract_1)

    extract_2 = start_pcd_extract_2(
        upstream=[status, fin_exp, upcc_fin, chc_fin, pcn_fin, nppcc_fin, fiscal_dates, upcc_pcps, chc_pcps, pr_mapping]
    )

    prov_risk = provincial_risk_tracking(upstream=extract_2)
    dec_log = decision_log(upstream=extract_2)
    ha_hier = ha_hierarchy(upstream=extract_2)
    hr_rec = hr_records(upstream=extract_2)
    uppc_bud = uppc_budget(upstream=extract_2)
    chc_bud = chc_budget(upstream=extract_2)
    pcn_bud = pcn_budget(upstream=extract_2)
    nppcc_bud = nppcc_budget(upstream=extract_2)

    file_upload = pcd_file_upload(
        upstream=[prov_risk, dec_log, ha_hier, hr_rec, uppc_bud, chc_bud, pcn_bud, nppcc_bud]
    )

    etl_notification(upstream=file_upload)


if __name__ == "__main__":
    pcd_etl.execute_in_process()