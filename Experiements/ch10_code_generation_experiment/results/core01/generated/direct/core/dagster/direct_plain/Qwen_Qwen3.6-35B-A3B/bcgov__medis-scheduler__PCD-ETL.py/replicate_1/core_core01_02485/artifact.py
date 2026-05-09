import requests
import logging
import subprocess
from dagster import op, job

logger = logging.getLogger(__name__)


@op
def check_pcd_sftp_folder():
    # Mechanism: container_run (Kubernetes job)
    logger.info("Executing Kubernetes job to check PCD SFTP folder...")
    # subprocess.run(["kubectl", "apply", "-f", "sftp_job_template.yaml"])
    return {"status": "sftp_checked"}


@op
def check_pcd_shared_folder(sftp_result):
    # Mechanism: container_run (Kubernetes job)
    logger.info("Executing Kubernetes job to check PCD shared folder...")
    # subprocess.run(["kubectl", "apply", "-f", "shared_dir_job_template.yaml"])
    return {"status": "shared_checked", "sftp": sftp_result}


@op
def start_pcd_extract_1(shared_result):
    logger.info("Initiating first phase of PCD data extraction...")
    return {"phase": 1, "status": "started", "shared": shared_result}


@op
def status_tracker(extract_1):
    # Mechanism: http_request
    logger.info("Fetching status tracker data from API...")
    try:
        # requests.get("{{var.value.pcd_status_tracker_url}}")
        pass
    except Exception as e:
        logger.warning(f"HTTP request failed (expected in local run): {e}")
    return {"data": "status_tracker", "extract_1": extract_1}


@op
def financial_expense(extract_1):
    # Mechanism: http_request
    logger.info("Fetching financial expense data from API...")
    try:
        # requests.get("{{var.value.pcd_financial_expense_url}}")
        pass
    except Exception as e:
        logger.warning(f"HTTP request failed (expected in local run): {e}")
    return {"data": "financial_expense", "extract_1": extract_1}


@op
def upcc_financial_reporting(extract_1):
    # Mechanism: http_request
    logger.info("Fetching UPCC financial reporting data from API...")
    try:
        # requests.get("{{var.value.pcd_upcc_financial_reporting_url}}")
        pass
    except Exception as e:
        logger.warning(f"HTTP request failed (expected in local run): {e}")
    return {"data": "upcc_financial_reporting", "extract_1": extract_1}


@op
def chc_financial_reporting(extract_1):
    # Mechanism: http_request
    logger.info("Fetching CHC financial reporting data from API...")
    try:
        # requests.get("{{var.value.pcd_chc_financial_reporting_url}}")
        pass
    except Exception as e:
        logger.warning(f"HTTP request failed (expected in local run): {e}")
    return {"data": "chc_financial_reporting", "extract_1": extract_1}


@op
def pcn_financial_reporting(extract_1):
    # Mechanism: http_request
    logger.info("Fetching PCN financial reporting data from API...")
    try:
        # requests.get("{{var.value.pcd_pcn_financial_reporting_url}}")
        pass
    except Exception as e:
        logger.warning(f"HTTP request failed (expected in local run): {e}")
    return {"data": "pcn_financial_reporting", "extract_1": extract_1}


@op
def nppcc_financial_reporting(extract_1):
    # Mechanism: http_request
    logger.info("Fetching NPPCC financial reporting data from API...")
    try:
        # requests.get("{{var.value.pcd_nppcc_financial_reporting_url}}")
        pass
    except Exception as e:
        logger.warning(f"HTTP request failed (expected in local run): {e}")
    return {"data": "nppcc_financial_reporting", "extract_1": extract_1}


@op
def fiscal_year_reporting_dates(extract_1):
    # Mechanism: http_request
    logger.info("Fetching fiscal year reporting dates from API...")
    try:
        # requests.get("{{var.value.pcd_fiscal_year_reporting_dates_url}}")
        pass
    except Exception as e:
        logger.warning(f"HTTP request failed (expected in local run): {e}")
    return {"data": "fiscal_year_reporting_dates", "extract_1": extract_1}


@op
def upcc_primary_care_patient_services(extract_1):
    # Mechanism: http_request
    logger.info("Fetching UPCC primary care patient services data from API...")
    try:
        # requests.get("{{var.value.pcd_upcc_pcps_url}}")
        pass
    except Exception as e:
        logger.warning(f"HTTP request failed (expected in local run): {e}")
    return {"data": "upcc_pcps", "extract_1": extract_1}


@op
def chc_primary_care_patient_services(extract_1):
    # Mechanism: http_request
    logger.info("Fetching CHC primary care patient services data from API...")
    try:
        # requests.get("{{var.value.pcd_chc_pcps_url}}")
        pass
    except Exception as e:
        logger.warning(f"HTTP request failed (expected in local run): {e}")
    return {"data": "chc_pcps", "extract_1": extract_1}


@op
def practitioner_role_mapping(extract_1):
    # Mechanism: http_request
    logger.info("Fetching practitioner role mapping data from API...")
    try:
        # requests.get("{{var.value.pcd_practitioner_role_mapping_url}}")
        pass
    except Exception as e:
        logger.warning(f"HTTP request failed (expected in local run): {e}")
    return {"data": "practitioner_role_mapping", "extract_1": extract_1}


@op
def start_pcd_extract_2(
    status, fin_exp, upcc_fin, chc_fin, pcn_fin,
    nppcc_fin, fiscal_dates, upcc_pcps, chc_pcps, pr_mapping
):
    logger.info("Initiating second phase of PCD data extraction...")
    return {
        "phase": 2,
        "status": "started",
        "data": {
            "status": status, "fin_exp": fin_exp, "upcc_fin": upcc_fin,
            "chc_fin": chc_fin, "pcn_fin": pcn_fin, "nppcc_fin": nppcc_fin,
            "fiscal_dates": fiscal_dates, "upcc_pcps": upcc_pcps,
            "chc_pcps": chc_pcps, "pr_mapping": pr_mapping
        }
    }


@op
def provincial_risk_tracking(extract_2):
    # Mechanism: http_request
    logger.info("Fetching provincial risk tracking data from API...")
    try:
        # requests.get("{{var.value.pcd_provincial_risk_tracking_url}}")
        pass
    except Exception as e:
        logger.warning(f"HTTP request failed (expected in local run): {e}")
    return {"data": "provincial_risk_tracking", "extract_2": extract_2}


@op
def decision_log(extract_2):
    # Mechanism: http_request
    logger.info("Fetching decision log data from API...")
    try:
        # requests.get("{{var.value.pcd_decision_log_url}}")
        pass
    except Exception as e:
        logger.warning(f"HTTP request failed (expected in local run): {e}")
    return {"data": "decision_log", "extract_2": extract_2}


@op
def ha_hierarchy(extract_2):
    # Mechanism: http_request
    logger.info("Fetching health authority hierarchy data from API...")
    try:
        # requests.get("{{var.value.pcd_ha_hierarchy_url}}")
        pass
    except Exception as e:
        logger.warning(f"HTTP request failed (expected in local run): {e}")
    return {"data": "ha_hierarchy", "extract_2": extract_2}


@op
def hr_records(extract_2):
    # Mechanism: http_request
    logger.info("Fetching HR records data from API...")
    try:
        # requests.get("{{var.value.pcd_hr_records_url}}")
        pass
    except Exception as e:
        logger.warning(f"HTTP request failed (expected in local run): {e}")
    return {"data": "hr_records", "extract_2": extract_2}


@op
def uppc_budget(extract_2):
    # Mechanism: http_request
    logger.info("Fetching UPCC budget data from API...")
    try:
        # requests.get("{{var.value.pcd_upcc_budget_url}}")
        pass
    except Exception as e:
        logger.warning(f"HTTP request failed (expected in local run): {e}")
    return {"data": "uppc_budget", "extract_2": extract_2}


@op
def chc_budget(extract_2):
    # Mechanism: http_request
    logger.info("Fetching CHC budget data from API...")
    try:
        # requests.get("{{var.value.pcd_chc_budget_url}}")
        pass
    except Exception as e:
        logger.warning(f"HTTP request failed (expected in local run): {e}")
    return {"data": "chc_budget", "extract_2": extract_2}


@op
def pcn_budget(extract_2):
    # Mechanism: http_request
    logger.info("Fetching PCN budget data from API...")
    try:
        # requests.get("{{var.value.pcd_pcn_budget_url}}")
        pass
    except Exception as e:
        logger.warning(f"HTTP request failed (expected in local run): {e}")
    return {"data": "pcn_budget", "extract_2": extract_2}


@op
def nppcc_budget(extract_2):
    # Mechanism: http_request
    logger.info("Fetching NPPCC budget data from API...")
    try:
        # requests.get("{{var.value.pcd_nppcc_budget_url}}")
        pass
    except Exception as e:
        logger.warning(f"HTTP request failed (expected in local run): {e}")
    return {"data": "nppcc_budget", "extract_2": extract_2}


@op
def pcd_file_upload(
    prov_risk, dec_log, ha_hier, hr_rec,
    uppc_bud, chc_bud, pcn_bud, nppcc_bud
):
    # Mechanism: container_run (Kubernetes job)
    logger.info("Uploading and processing PCD files via Kubernetes job...")
    # subprocess.run(["kubectl", "apply", "-f", "pcd_job_template.yaml"])
    return {
        "status": "uploaded",
        "data": {
            "prov_risk": prov_risk, "dec_log": dec_log, "ha_hier": ha_hier,
            "hr_rec": hr_rec, "uppc_bud": uppc_bud, "chc_bud": chc_bud,
            "pcn_bud": pcn_bud, "nppcc_bud": nppcc_bud
        }
    }


@op
def etl_notification(upload_result):
    # Mechanism: notification
    logger.info("Sending email notification based on pipeline execution results...")
    # smtplib.sendmail(...) or requests.post(webhook_url)
    return {"status": "notified", "upload": upload_result}


@job
def pcd_etl():
    sftp_check = check_pcd_sftp_folder()
    shared_check = check_pcd_shared_folder(sftp_check)
    extract_1 = start_pcd_extract_1(shared_check)

    status = status_tracker(extract_1)
    fin_exp = financial_expense(extract_1)
    upcc_fin = upcc_financial_reporting(extract_1)
    chc_fin = chc_financial_reporting(extract_1)
    pcn_fin = pcn_financial_reporting(extract_1)
    nppcc_fin = nppcc_financial_reporting(extract_1)
    fiscal_dates = fiscal_year_reporting_dates(extract_1)
    upcc_pcps = upcc_primary_care_patient_services(extract_1)
    chc_pcps = chc_primary_care_patient_services(extract_1)
    pr_mapping = practitioner_role_mapping(extract_1)

    extract_2 = start_pcd_extract_2(
        status, fin_exp, upcc_fin, chc_fin, pcn_fin,
        nppcc_fin, fiscal_dates, upcc_pcps, chc_pcps, pr_mapping
    )

    prov_risk = provincial_risk_tracking(extract_2)
    dec_log = decision_log(extract_2)
    ha_hier = ha_hierarchy(extract_2)
    hr_rec = hr_records(extract_2)
    uppc_bud = uppc_budget(extract_2)
    chc_bud = chc_budget(extract_2)
    pcn_bud = pcn_budget(extract_2)
    nppcc_bud = nppcc_budget(extract_2)

    upload = pcd_file_upload(
        prov_risk, dec_log, ha_hier, hr_rec,
        uppc_bud, chc_bud, pcn_bud, nppcc_bud
    )

    etl_notification(upload)


if __name__ == "__main__":
    pcd_etl.execute_in_process()