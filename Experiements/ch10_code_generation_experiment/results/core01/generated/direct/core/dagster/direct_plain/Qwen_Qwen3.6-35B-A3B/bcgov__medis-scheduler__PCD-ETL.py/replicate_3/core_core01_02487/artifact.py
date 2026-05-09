import logging
import requests
from dagster import op, job

logger = logging.getLogger(__name__)


@op(config_schema={"job_template_file": str})
def check_pcd_sftp_folder(context):
    # Mechanism: container_run
    template = context.op_config["job_template_file"]
    logger.info(f"container_run: Checking PCD SFTP folder via {template}")
    return {"status": "sftp_checked"}


@op(config_schema={"job_template_file": str})
def check_pcd_shared_folder(context, sftp_result):
    # Mechanism: container_run
    template = context.op_config["job_template_file"]
    logger.info(f"container_run: Checking PCD shared folder via {template}")
    return {"status": "shared_checked"}


@op
def start_pcd_extract_1(context, shared_result):
    # Mechanism: unknown
    logger.info("unknown: Starting first phase of PCD data extraction")
    return {"phase": 1, "status": "started"}


@op(config_schema={"endpoint": str})
def status_tracker(context, extract1_result):
    # Mechanism: http_request
    url = context.op_config["endpoint"]
    logger.info(f"http_request: Extracting status tracker data from {url}")
    try:
        resp = requests.get(url, timeout=30)
        resp.raise_for_status()
        return {"source": "status_tracker", "data": resp.json()}
    except Exception as e:
        logger.warning(f"http_request: Failed for status_tracker: {e}")
        return {"source": "status_tracker", "error": str(e)}


@op(config_schema={"endpoint": str})
def financial_expense(context, extract1_result):
    # Mechanism: http_request
    url = context.op_config["endpoint"]
    logger.info(f"http_request: Extracting financial expense data from {url}")
    try:
        resp = requests.get(url, timeout=30)
        resp.raise_for_status()
        return {"source": "financial_expense", "data": resp.json()}
    except Exception as e:
        logger.warning(f"http_request: Failed for financial_expense: {e}")
        return {"source": "financial_expense", "error": str(e)}


@op(config_schema={"endpoint": str})
def upcc_financial_reportingr(context, extract1_result):
    # Mechanism: http_request
    url = context.op_config["endpoint"]
    logger.info(f"http_request: Extracting UPCC financial reporting data from {url}")
    try:
        resp = requests.get(url, timeout=30)
        resp.raise_for_status()
        return {"source": "upcc_financial_reportingr", "data": resp.json()}
    except Exception as e:
        logger.warning(f"http_request: Failed for upcc_financial_reportingr: {e}")
        return {"source": "upcc_financial_reportingr", "error": str(e)}


@op(config_schema={"endpoint": str})
def chc_financial_reporting(context, extract1_result):
    # Mechanism: http_request
    url = context.op_config["endpoint"]
    logger.info(f"http_request: Extracting CHC financial reporting data from {url}")
    try:
        resp = requests.get(url, timeout=30)
        resp.raise_for_status()
        return {"source": "chc_financial_reporting", "data": resp.json()}
    except Exception as e:
        logger.warning(f"http_request: Failed for chc_financial_reporting: {e}")
        return {"source": "chc_financial_reporting", "error": str(e)}


@op(config_schema={"endpoint": str})
def pcn_financial_reporting(context, extract1_result):
    # Mechanism: http_request
    url = context.op_config["endpoint"]
    logger.info(f"http_request: Extracting PCN financial reporting data from {url}")
    try:
        resp = requests.get(url, timeout=30)
        resp.raise_for_status()
        return {"source": "pcn_financial_reporting", "data": resp.json()}
    except Exception as e:
        logger.warning(f"http_request: Failed for pcn_financial_reporting: {e}")
        return {"source": "pcn_financial_reporting", "error": str(e)}


@op(config_schema={"endpoint": str})
def nppcc_financial_reporting(context, extract1_result):
    # Mechanism: http_request
    url = context.op_config["endpoint"]
    logger.info(f"http_request: Extracting NPPCC financial reporting data from {url}")
    try:
        resp = requests.get(url, timeout=30)
        resp.raise_for_status()
        return {"source": "nppcc_financial_reporting", "data": resp.json()}
    except Exception as e:
        logger.warning(f"http_request: Failed for nppcc_financial_reporting: {e}")
        return {"source": "nppcc_financial_reporting", "error": str(e)}


@op(config_schema={"endpoint": str})
def fiscal_year_reporting_dates(context, extract1_result):
    # Mechanism: http_request
    url = context.op_config["endpoint"]
    logger.info(f"http_request: Extracting fiscal year reporting dates from {url}")
    try:
        resp = requests.get(url, timeout=30)
        resp.raise_for_status()
        return {"source": "fiscal_year_reporting_dates", "data": resp.json()}
    except Exception as e:
        logger.warning(f"http_request: Failed for fiscal_year_reporting_dates: {e}")
        return {"source": "fiscal_year_reporting_dates", "error": str(e)}


@op(config_schema={"endpoint": str})
def upcc_primary_care_patient_services(context, extract1_result):
    # Mechanism: http_request
    url = context.op_config["endpoint"]
    logger.info(f"http_request: Extracting UPCC primary care patient services data from {url}")
    try:
        resp = requests.get(url, timeout=30)
        resp.raise_for_status()
        return {"source": "upcc_primary_care_patient_services", "data": resp.json()}
    except Exception as e:
        logger.warning(f"http_request: Failed for upcc_primary_care_patient_services: {e}")
        return {"source": "upcc_primary_care_patient_services", "error": str(e)}


@op(config_schema={"endpoint": str})
def chc_primary_care_patient_services(context, extract1_result):
    # Mechanism: http_request
    url = context.op_config["endpoint"]
    logger.info(f"http_request: Extracting CHC primary care patient services data from {url}")
    try:
        resp = requests.get(url, timeout=30)
        resp.raise_for_status()
        return {"source": "chc_primary_care_patient_services", "data": resp.json()}
    except Exception as e:
        logger.warning(f"http_request: Failed for chc_primary_care_patient_services: {e}")
        return {"source": "chc_primary_care_patient_services", "error": str(e)}


@op(config_schema={"endpoint": str})
def practitioner_role_mapping(context, extract1_result):
    # Mechanism: http_request
    url = context.op_config["endpoint"]
    logger.info(f"http_request: Extracting practitioner role mapping data from {url}")
    try:
        resp = requests.get(url, timeout=30)
        resp.raise_for_status()
        return {"source": "practitioner_role_mapping", "data": resp.json()}
    except Exception as e:
        logger.warning(f"http_request: Failed for practitioner_role_mapping: {e}")
        return {"source": "practitioner_role_mapping", "error": str(e)}


@op
def start_pcd_extract_2(context, status_out, fin_exp_out, upcc_fin_out, chc_fin_out,
                        pcn_fin_out, nppcc_fin_out, fiscal_out, upcc_pcps_out,
                        chc_pcps_out, prac_out):
    # Mechanism: unknown
    logger.info("unknown: Starting second phase of PCD data extraction")
    return {"phase": 2, "status": "started"}


@op(config_schema={"endpoint": str})
def provincial_risk_tracking(context, extract2_result):
    # Mechanism: http_request
    url = context.op_config["endpoint"]
    logger.info(f"http_request: Extracting provincial risk tracking data from {url}")
    try:
        resp = requests.get(url, timeout=30)
        resp.raise_for_status()
        return {"source": "provincial_risk_tracking", "data": resp.json()}
    except Exception as e:
        logger.warning(f"http_request: Failed for provincial_risk_tracking: {e}")
        return {"source": "provincial_risk_tracking", "error": str(e)}


@op(config_schema={"endpoint": str})
def decision_log(context, extract2_result):
    # Mechanism: http_request
    url = context.op_config["endpoint"]
    logger.info(f"http_request: Extracting decision log data from {url}")
    try:
        resp = requests.get(url, timeout=30)
        resp.raise_for_status()
        return {"source": "decision_log", "data": resp.json()}
    except Exception as e:
        logger.warning(f"http_request: Failed for decision_log: {e}")
        return {"source": "decision_log", "error": str(e)}


@op(config_schema={"endpoint": str})
def ha_hierarchy(context, extract2_result):
    # Mechanism: http_request
    url = context.op_config["endpoint"]
    logger.info(f"http_request: Extracting health authority hierarchy data from {url}")
    try:
        resp = requests.get(url, timeout=30)
        resp.raise_for_status()
        return {"source": "ha_hierarchy", "data": resp.json()}
    except Exception as e:
        logger.warning(f"http_request: Failed for ha_hierarchy: {e}")
        return {"source": "ha_hierarchy", "error": str(e)}


@op(config_schema={"endpoint": str})
def hr_records(context, extract2_result):
    # Mechanism: http_request
    url = context.op_config["endpoint"]
    logger.info(f"http_request: Extracting HR records data from {url}")
    try:
        resp = requests.get(url, timeout=30)
        resp.raise_for_status()
        return {"source": "hr_records", "data": resp.json()}
    except Exception as e:
        logger.warning(f"http_request: Failed for hr_records: {e}")
        return {"source": "hr_records", "error": str(e)}


@op(config_schema={"endpoint": str})
def uppc_budget(context, extract2_result):
    # Mechanism: http_request
    url = context.op_config["endpoint"]
    logger.info(f"http_request: Extracting UPCC budget data from {url}")
    try:
        resp = requests.get(url, timeout=30)
        resp.raise_for_status()
        return {"source": "uppc_budget", "data": resp.json()}
    except Exception as e:
        logger.warning(f"http_request: Failed for uppc_budget: {e}")
        return {"source": "uppc_budget", "error": str(e)}


@op(config_schema={"endpoint": str})
def chc_budget(context, extract2_result):
    # Mechanism: http_request
    url = context.op_config["endpoint"]
    logger.info(f"http_request: Extracting CHC budget data from {url}")
    try:
        resp = requests.get(url, timeout=30)
        resp.raise_for_status()
        return {"source": "chc_budget", "data": resp.json()}
    except Exception as e:
        logger.warning(f"http_request: Failed for chc_budget: {e}")
        return {"source": "chc_budget", "error": str(e)}


@op(config_schema={"endpoint": str})
def pcn_budget(context, extract2_result):
    # Mechanism: http_request
    url = context.op_config["endpoint"]
    logger.info(f"http_request: Extracting PCN budget data from {url}")
    try:
        resp = requests.get(url, timeout=30)
        resp.raise_for_status()
        return {"source": "pcn_budget", "data": resp.json()}
    except Exception as e:
        logger.warning(f"http_request: Failed for pcn_budget: {e}")
        return {"source": "pcn_budget", "error": str(e)}


@op(config_schema={"endpoint": str})
def nppcc_budget(context, extract2_result):
    # Mechanism: http_request
    url = context.op_config["endpoint"]
    logger.info(f"http_request: Extracting NPPCC budget data from {url}")
    try:
        resp = requests.get(url, timeout=30)
        resp.raise_for_status()
        return {"source": "nppcc_budget", "data": resp.json()}
    except Exception as e:
        logger.warning(f"http_request: Failed for nppcc_budget: {e}")
        return {"source": "nppcc_budget", "error": str(e)}


@op(config_schema={"job_template_file": str})
def pcd_file_upload(context, prov_risk_out, dec_log_out, ha_out, hr_out,
                    uppc_out, chc_out, pcn_out, nppcc_out):
    # Mechanism: container_run
    template = context.op_config["job_template_file"]
    logger.info(f"container_run: Uploading and processing PCD files via {template}")
    return {"status": "uploaded"}


@op(config_schema={"status": str, "message": str})
def etl_notification(context, upload_result):
    # Mechanism: notification
    status = context.op_config.get("status", "success")
    message = context.op_config.get("message", "ETL completed successfully")
    logger.info(f"notification: Sending email notification for {status} - {message}")
    return {"notified": True}


@job(
    config={
        "sftp_job": {"job_template_file": "sftp_job_template.yaml"},
        "shared_job": {"job_template_file": "shared_job_template.yaml"},
        "upload_job": {"job_template_file": "upload_job_template.yaml"},
        "notification": {"status": "success", "message": "ETL completed successfully"}
    }
)
def pcd_etl():
    sftp_res = check_pcd_sftp_folder()
    shared_res = check_pcd_shared_folder(sftp_res)
    extract1_res = start_pcd_extract_1(shared_res)

    status_res = status_tracker(extract1_res)
    fin_exp_res = financial_expense(extract1_res)
    upcc_fin_res = upcc_financial_reportingr(extract1_res)
    chc_fin_res = chc_financial_reporting(extract1_res)
    pcn_fin_res = pcn_financial_reporting(extract1_res)
    nppcc_fin_res = nppcc_financial_reporting(extract1_res)
    fiscal_res = fiscal_year_reporting_dates(extract1_res)
    upcc_pcps_res = upcc_primary_care_patient_services(extract1_res)
    chc_pcps_res = chc_primary_care_patient_services(extract1_res)
    prac_res = practitioner_role_mapping(extract1_res)

    extract2_res = start_pcd_extract_2(
        status_res, fin_exp_res, upcc_fin_res, chc_fin_res,
        pcn_fin_res, nppcc_fin_res, fiscal_res, upcc_pcps_res,
        chc_pcps_res, prac_res
    )

    prov_risk_res = provincial_risk_tracking(extract2_res)
    dec_log_res = decision_log(extract2_res)
    ha_res = ha_hierarchy(extract2_res)
    hr_res = hr_records(extract2_res)
    uppc_res = uppc_budget(extract2_res)
    chc_res = chc_budget(extract2_res)
    pcn_res = pcn_budget(extract2_res)
    nppcc_res = nppcc_budget(extract2_res)

    upload_res = pcd_file_upload(
        prov_risk_res, dec_log_res, ha_res, hr_res,
        uppc_res, chc_res, pcn_res, nppcc_res
    )

    etl_notification(upload_res)


if __name__ == "__main__":
    pcd_etl.execute_in_process()