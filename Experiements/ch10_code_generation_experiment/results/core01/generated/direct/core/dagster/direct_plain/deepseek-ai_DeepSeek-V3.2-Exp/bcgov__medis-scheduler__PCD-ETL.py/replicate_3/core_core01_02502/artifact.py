import json
import os
import subprocess
import time
from typing import Any, Dict, List

import requests
from dagster import Config, In, Nothing, OpExecutionContext, Out, job, op
from dagster._utils import file_relative_path


class KubernetesJobConfig(Config):
    job_template_file: str = "job_template.yaml"


class HttpRequestConfig(Config):
    endpoint: str = "http://example.com/api"


class NotificationConfig(Config):
    email_to: str = "admin@example.com"
    email_from: str = "noreply@example.com"


@op
def check_pcd_sftp_folder(context: OpExecutionContext, config: KubernetesJobConfig) -> str:
    """Check PCD SFTP folder for data availability."""
    context.log.info(f"Running Kubernetes job from template: {config.job_template_file}")
    # Simulate running a Kubernetes job
    # In a real scenario, you would use kubernetes client to create a job
    result = f"SFTP folder check completed using {config.job_template_file}"
    context.log.info(result)
    return result


@op
def check_pcd_shared_folder(context: OpExecutionContext, config: KubernetesJobConfig) -> str:
    """Check PCD shared folder for data availability."""
    context.log.info(f"Running Kubernetes job from template: {config.job_template_file}")
    # Simulate running a Kubernetes job
    result = f"Shared folder check completed using {config.job_template_file}"
    context.log.info(result)
    return result


@op(ins={"folder_check_result": In(str)})
def start_pcd_extract_1(context: OpExecutionContext, folder_check_result: str) -> Dict[str, Any]:
    """Start first phase of PCD data extraction."""
    context.log.info("Starting PCD Extract Phase 1")
    # Since mechanism is unknown, we simulate a simple step
    return {"phase": 1, "status": "started", "dependencies_met": True}


@op(
    ins={
        "status_tracker_result": In(str),
        "financial_expense_result": In(str),
        "upcc_financial_reporting_result": In(str),
        "chc_financial_reporting_result": In(str),
        "pcn_financial_reporting_result": In(str),
        "nppcc_financial_reporting_result": In(str),
        "fiscal_year_reporting_dates_result": In(str),
        "upcc_primary_care_patient_services_result": In(str),
        "chc_primary_care_patient_services_result": In(str),
        "practitioner_role_mapping_result": In(str),
    }
)
def start_pcd_extract_2(
    context: OpExecutionContext,
    status_tracker_result: str,
    financial_expense_result: str,
    upcc_financial_reporting_result: str,
    chc_financial_reporting_result: str,
    pcn_financial_reporting_result: str,
    nppcc_financial_reporting_result: str,
    fiscal_year_reporting_dates_result: str,
    upcc_primary_care_patient_services_result: str,
    chc_primary_care_patient_services_result: str,
    practitioner_role_mapping_result: str,
) -> Dict[str, Any]:
    """Start second phase of PCD data extraction."""
    context.log.info("Starting PCD Extract Phase 2")
    # Collect all results for logging
    all_results = [
        status_tracker_result,
        financial_expense_result,
        upcc_financial_reporting_result,
        chc_financial_reporting_result,
        pcn_financial_reporting_result,
        nppcc_financial_reporting_result,
        fiscal_year_reporting_dates_result,
        upcc_primary_care_patient_services_result,
        chc_primary_care_patient_services_result,
        practitioner_role_mapping_result,
    ]
    context.log.info(f"Received {len(all_results)} API results")
    return {"phase": 2, "status": "started", "api_results_count": len(all_results)}


@op(ins={"extract_1_output": In(Dict[str, Any])}, out=Out(str))
def financial_expense(context: OpExecutionContext, extract_1_output: Dict[str, Any], config: HttpRequestConfig) -> str:
    """Extract financial expense data from PCD API."""
    context.log.info(f"Calling financial expense endpoint: {config.endpoint}")
    try:
        response = requests.get(config.endpoint, timeout=30)
        response.raise_for_status()
        data = response.json()
        context.log.info(f"Financial expense data retrieved: {len(data)} records")
        return f"Financial expense data: {len(data)} records"
    except Exception as e:
        context.log.error(f"Failed to fetch financial expense data: {e}")
        raise


@op(ins={"extract_1_output": In(Dict[str, Any])}, out=Out(str))
def upcc_financial_reportingr(
    context: OpExecutionContext, extract_1_output: Dict[str, Any], config: HttpRequestConfig
) -> str:
    """Extract UPCC financial reporting data from PCD API."""
    context.log.info(f"Calling UPCC financial reporting endpoint: {config.endpoint}")
    try:
        response = requests.get(config.endpoint, timeout=30)
        response.raise_for_status()
        data = response.json()
        context.log.info(f"UPCC financial reporting data retrieved: {len(data)} records")
        return f"UPCC financial reporting data: {len(data)} records"
    except Exception as e:
        context.log.error(f"Failed to fetch UPCC financial reporting data: {e}")
        raise


@op(ins={"extract_1_output": In(Dict[str, Any])}, out=Out(str))
def chc_financial_reporting(
    context: OpExecutionContext, extract_1_output: Dict[str, Any], config: HttpRequestConfig
) -> str:
    """Extract CHC financial reporting data from PCD API."""
    context.log.info(f"Calling CHC financial reporting endpoint: {config.endpoint}")
    try:
        response = requests.get(config.endpoint, timeout=30)
        response.raise_for_status()
        data = response.json()
        context.log.info(f"CHC financial reporting data retrieved: {len(data)} records")
        return f"CHC financial reporting data: {len(data)} records"
    except Exception as e:
        context.log.error(f"Failed to fetch CHC financial reporting data: {e}")
        raise


@op(ins={"extract_1_output": In(Dict[str, Any])}, out=Out(str))
def pcn_financial_reporting(
    context: OpExecutionContext, extract_1_output: Dict[str, Any], config: HttpRequestConfig
) -> str:
    """Extract PCN financial reporting data from PCD API."""
    context.log.info(f"Calling PCN financial reporting endpoint: {config.endpoint}")
    try:
        response = requests.get(config.endpoint, timeout=30)
        response.raise_for_status()
        data = response.json()
        context.log.info(f"PCN financial reporting data retrieved: {len(data)} records")
        return f"PCN financial reporting data: {len(data)} records"
    except Exception as e:
        context.log.error(f"Failed to fetch PCN financial reporting data: {e}")
        raise


@op(ins={"extract_1_output": In(Dict[str, Any])}, out=Out(str))
def nppcc_financial_reporting(
    context: OpExecutionContext, extract_1_output: Dict[str, Any], config: HttpRequestConfig
) -> str:
    """Extract NPPCC financial reporting data from PCD API."""
    context.log.info(f"Calling NPPCC financial reporting endpoint: {config.endpoint}")
    try:
        response = requests.get(config.endpoint, timeout=30)
        response.raise_for_status()
        data = response.json()
        context.log.info(f"NPPCC financial reporting data retrieved: {len(data)} records")
        return f"NPPCC financial reporting data: {len(data)} records"
    except Exception as e:
        context.log.error(f"Failed to fetch NPPCC financial reporting data: {e}")
        raise


@op(ins={"extract_1_output": In(Dict[str, Any])}, out=Out(str))
def fiscal_year_reporting_dates(
    context: OpExecutionContext, extract_1_output: Dict[str, Any], config: HttpRequestConfig
) -> str:
    """Extract fiscal year reporting dates from PCD API."""
    context.log.info(f"Calling fiscal year reporting dates endpoint: {config.endpoint}")
    try:
        response = requests.get(config.endpoint, timeout=30)
        response.raise_for_status()
        data = response.json()
        context.log.info(f"Fiscal year reporting dates retrieved: {len(data)} records")
        return f"Fiscal year reporting dates: {len(data)} records"
    except Exception as e:
        context.log.error(f"Failed to fetch fiscal year reporting dates: {e}")
        raise


@op(ins={"extract_1_output": In(Dict[str, Any])}, out=Out(str))
def upcc_primary_care_patient_services(
    context: OpExecutionContext, extract_1_output: Dict[str, Any], config: HttpRequestConfig
) -> str:
    """Extract UPCC primary care patient services data from PCD API."""
    context.log.info(f"Calling UPCC primary care patient services endpoint: {config.endpoint}")
    try:
        response = requests.get(config.endpoint, timeout=30)
        response.raise_for_status()
        data = response.json()
        context.log.info(f"UPCC primary care patient services data retrieved: {len(data)} records")
        return f"UPCC primary care patient services data: {len(data)} records"
    except Exception as e:
        context.log.error(f"Failed to fetch UPCC primary care patient services data: {e}")
        raise


@op(ins={"extract_1_output": In(Dict[str, Any])}, out=Out(str))
def chc_primary_care_patient_services(
    context: OpExecutionContext, extract_1_output: Dict[str, Any], config: HttpRequestConfig
) -> str:
    """Extract CHC primary care patient services data from PCD API."""
    context.log.info(f"Calling CHC primary care patient services endpoint: {config.endpoint}")
    try:
        response = requests.get(config.endpoint, timeout=30)
        response.raise_for_status()
        data = response.json()
        context.log.info(f"CHC primary care patient services data retrieved: {len(data)} records")
        return f"CHC primary care patient services data: {len(data)} records"
    except Exception as e:
        context.log.error(f"Failed to fetch CHC primary care patient services data: {e}")
        raise


@op(ins={"extract_1_output": In(Dict[str, Any])}, out=Out(str))
def practitioner_role_mapping(
    context: OpExecutionContext, extract_1_output: Dict[str, Any], config: HttpRequestConfig
) -> str:
    """Extract practitioner role mapping data from PCD API."""
    context.log.info(f"Calling practitioner role mapping endpoint: {config.endpoint}")
    try:
        response = requests.get(config.endpoint, timeout=30)
        response.raise_for_status()
        data = response.json()
        context.log.info(f"Practitioner role mapping data retrieved: {len(data)} records")
        return f"Practitioner role mapping data: {len(data)} records"
    except Exception as e:
        context.log.error(f"Failed to fetch practitioner role mapping data: {e}")
        raise


@op(ins={"extract_1_output": In(Dict[str, Any])}, out=Out(str))
def status_tracker(
    context: OpExecutionContext, extract_1_output: Dict[str, Any], config: HttpRequestConfig
) -> str:
    """Extract status tracker data from PCD API."""
    context.log.info(f"Calling status tracker endpoint: {config.endpoint}")
    try:
        response = requests.get(config.endpoint, timeout=30)
        response.raise_for_status()
        data = response.json()
        context.log.info(f"Status tracker data retrieved: {len(data)} records")
        return f"Status tracker data: {len(data)} records"
    except Exception as e:
        context.log.error(f"Failed to fetch status tracker data: {e}")
        raise


@op(ins={"extract_2_output": In(Dict[str, Any])}, out=Out(str))
def hr_records(context: OpExecutionContext, extract_2_output: Dict[str, Any], config: HttpRequestConfig) -> str:
    """Extract HR records data from PCD API."""
    context.log.info(f"Calling HR records endpoint: {config.endpoint}")
    try:
        response = requests.get(config.endpoint, timeout=30)
        response.raise_for_status()
        data = response.json()
        context.log.info(f"HR records data retrieved: {len(data)} records")
        return f"HR records data: {len(data)} records"
    except Exception as e:
        context.log.error(f"Failed to fetch HR records data: {e}")
        raise


@op(ins={"extract_2_output": In(Dict[str, Any])}, out=Out(str))
def provincial_risk_tracking(
    context: OpExecutionContext, extract_2_output: Dict[str, Any], config: HttpRequestConfig
) -> str:
    """Extract provincial risk tracking data from PCD API."""
    context.log.info(f"Calling provincial risk tracking endpoint: {config.endpoint}")
    try:
        response = requests.get(config.endpoint, timeout=30)
        response.raise_for_status()
        data = response.json()
        context.log.info(f"Provincial risk tracking data retrieved: {len(data)} records")
        return f"Provincial risk tracking data: {len(data)} records"
    except Exception as e:
        context.log.error(f"Failed to fetch provincial risk tracking data: {e}")
        raise


@op(ins={"extract_2_output": In(Dict[str, Any])}, out=Out(str))
def decision_log(context: OpExecutionContext, extract_2_output: Dict[str, Any], config: HttpRequestConfig) -> str:
    """Extract decision log data from PCD API."""
    context.log.info(f"Calling decision log endpoint: {config.endpoint}")
    try:
        response = requests.get(config.endpoint, timeout=30)
        response.raise_for_status()
        data = response.json()
        context.log.info(f"Decision log data retrieved: {len(data)} records")
        return f"Decision log data: {len(data)} records"
    except Exception as e:
        context.log.error(f"Failed to fetch decision log data: {e}")
        raise


@op(ins={"extract_2_output": In(Dict[str, Any])}, out=Out(str))
def ha_hierarchy(context: OpExecutionContext, extract_2_output: Dict[str, Any], config: HttpRequestConfig) -> str:
    """Extract health authority hierarchy data from PCD API."""
    context.log.info(f"Calling HA hierarchy endpoint: {config.endpoint}")
    try:
        response = requests.get(config.endpoint, timeout=30)
        response.raise_for_status()
        data = response.json()
        context.log.info(f"HA hierarchy data retrieved: {len(data)} records")
        return f"HA hierarchy data: {len(data)} records"
    except Exception as e:
        context.log.error(f"Failed to fetch HA hierarchy data: {e}")
        raise


@op(ins={"extract_2_output": In(Dict[str, Any])}, out=Out(str))
def uppc_budget(context: OpExecutionContext, extract_2_output: Dict[str, Any], config: HttpRequestConfig) -> str:
    """Extract UPCC budget data from PCD API."""
    context.log.info(f"Calling UPCC budget endpoint: {config.endpoint}")
    try:
        response = requests.get(config.endpoint, timeout=30)
        response.raise_for_status()
        data = response.json()
        context.log.info(f"UPCC budget data retrieved: {len(data)} records")
        return f"UPCC budget data: {len(data)} records"
    except Exception as e:
        context.log.error(f"Failed to fetch UPCC budget data: {e}")
        raise


@op(ins={"extract_2_output": In(Dict[str, Any])}, out=Out(str))
def chc_budget(context: OpExecutionContext, extract_2_output: Dict[str, Any], config: HttpRequestConfig) -> str:
    """Extract CHC budget data from PCD API."""
    context.log.info(f"Calling CHC budget endpoint: {config.endpoint}")
    try:
        response = requests.get(config.endpoint, timeout=30)
        response.raise_for_status()
        data = response.json()
        context.log.info(f"CHC budget data retrieved: {len(data)} records")
        return f"CHC budget data: {len(data)} records"
    except Exception as e:
        context.log.error(f"Failed to fetch CHC budget data: {e}")
        raise


@op(ins={"extract_2_output": In(Dict[str, Any])}, out=Out(str))
def pcn_budget(context: OpExecutionContext, extract_2_output: Dict[str, Any], config: HttpRequestConfig) -> str:
    """Extract PCN budget data from PCD API."""
    context.log.info(f"Calling PCN budget endpoint: {config.endpoint}")
    try:
        response = requests.get(config.endpoint, timeout=30)
        response.raise_for_status()
        data = response.json()
        context.log.info(f"PCN budget data retrieved: {len(data)} records")
        return f"PCN budget data: {len(data)} records"
    except Exception as e:
        context.log.error(f"Failed to fetch PCN budget data: {e}")
        raise


@op(ins={"extract_2_output": In(Dict[str, Any])}, out=Out(str))
def nppcc_budget(context: OpExecutionContext, extract_2_output: Dict[str, Any], config: HttpRequestConfig) -> str:
    """Extract NPPCC budget data from PCD API."""
    context.log.info(f"Calling NPPCC budget endpoint: {config.endpoint}")
    try:
        response = requests.get(config.endpoint, timeout=30)
        response.raise_for_status()
        data = response.json()
        context.log.info(f"NPPCC budget data retrieved: {len(data)} records")
        return f"NPPCC budget data: {len(data)} records"
    except Exception as e:
        context.log.error(f"Failed to fetch NPPCC budget data: {e}")
        raise


@op(
    ins={
        "provincial_risk_tracking_result": In(str),
        "decision_log_result": In(str),
        "ha_hierarchy_result": In(str),
        "hr_records_result": In(str),
        "uppc_budget_result": In(str),
        "chc_budget_result": In(str),
        "pcn_budget_result": In(str),
        "nppcc_budget_result": In(str),
    }
)
def pcd_file_upload(
    context: OpExecutionContext,
    provincial_risk_tracking_result: str,
    decision_log_result: str,
    ha_hierarchy_result: str,
    hr_records_result: str,
    uppc_budget_result: str,
    chc_budget_result: str,
    pcn_budget_result: str,
    nppcc_budget_result: str,
    config: KubernetesJobConfig,
) -> str:
    """Upload and process PCD files using Kubernetes job."""
    context.log.info(f"Running PCD file upload Kubernetes job from template: {config.job_template_file}")
    # Simulate running a Kubernetes job
    all_results = [
        provincial_risk_tracking_result,
        decision_log_result,
        ha_hierarchy_result,
        hr_records_result,
        uppc_budget_result,
        chc_budget_result,
        pcn_budget_result,
        nppcc_budget_result,
    ]
    context.log.info(f"Processing {len(all_results)} API results for file upload")
    result = f"PCD file upload completed using {config.job_template_file}"
    context.log.info(result)
    return result


@op(ins={"upload_result": In(str)})
def etl_notification(context: OpExecutionContext, upload_result: str, config: NotificationConfig) -> None:
    """Send email notification based on pipeline execution results."""
    context.log.info(f"Sending email notification to {config.email_to}")
    # Simulate sending an email
    email_body = f"""
    PCD ETL Pipeline completed.

    Result: {upload_result}

    Timestamp: {time.strftime('%Y-%m-%d %H:%M:%S')}
    """
    context.log.info(f"Email notification prepared:\n{email_body}")
    # In a real scenario, you would use an email library or service
    context.log.info(f"Email sent from {config.email_from} to {config.email_to}")


@job
def pcd_etl():
    """Main PCD ETL pipeline."""
    # Step 1: Check SFTP folder
    sftp_check = check_pcd_sftp_folder()

    # Step 2: Check shared folder (depends on SFTP check)
    shared_check = check_pcd_shared_folder(sftp_check)

    # Step 3: Start first extract phase (depends on shared folder check)
    extract_1 = start_pcd_extract_1(shared_check)

    # Fan-out: Multiple API calls in parallel, all depend on extract_1
    financial_expense_result = financial_expense(extract_1)
    upcc_financial_reporting_result = upcc_financial_reportingr(extract_1)
    chc_financial_reporting_result = chc_financial_reporting(extract_1)
    pcn_financial_reporting_result = pcn_financial_reporting(extract_1)
    nppcc_financial_reporting_result = nppcc_financial_reporting(extract_1)
    fiscal_year_reporting_dates_result = fiscal_year_reporting_dates(extract_1)
    upcc_primary_care_patient_services_result = upcc_primary_care_patient_services(extract_1)
    chc_primary_care_patient_services_result = chc_primary_care_patient_services(extract_1)
    practitioner_role_mapping_result = practitioner_role_mapping(extract_1)
    status_tracker_result = status_tracker(extract_1)

    # Step 4: Start second extract phase (depends on all API results from first phase)
    extract_2 = start_pcd_extract_2(
        status_tracker_result=status_tracker_result,
        financial_expense_result=financial_expense_result,
        upcc_financial_reporting_result=upcc_financial_reporting_result,
        chc_financial_reporting_result=chc_financial_reporting_result,
        pcn_financial_reporting_result=pcn_financial_reporting_result,
        nppcc_financial_reporting_result=nppcc_financial_reporting_result,
        fiscal_year_reporting_dates_result=fiscal_year_reporting_dates_result,
        upcc_primary_care_patient_services_result=upcc_primary_care_patient_services_result,
        chc_primary_care_patient_services_result=chc_primary_care_patient_services_result,
        practitioner_role_mapping_result=practitioner_role_mapping_result,
    )

    # Fan-out: More API calls in parallel, all depend on extract_2
    hr_records_result = hr_records(extract_2)
    provincial_risk_tracking_result = provincial_risk_tracking(extract_2)
    decision_log_result = decision_log(extract_2)
    ha_hierarchy_result = ha_hierarchy(extract_2)
    uppc_budget_result = uppc_budget(extract_2)
    chc_budget_result = chc_budget(extract_2)
    pcn_budget_result = pcn_budget(extract_2)
    nppcc_budget_result = nppcc_budget(extract_2)

    # Step 5: File upload (depends on all second-phase API results)
    upload_result = pcd_file_upload(
        provincial_risk_tracking_result=provincial_risk_tracking_result,
        decision_log_result=decision_log_result,
        ha_hierarchy_result=ha_hierarchy_result,
        hr_records_result=hr_records_result,
        uppc_budget_result=uppc_budget_result,
        chc_budget_result=chc_budget_result,
        pcn_budget_result=pcn_budget_result,
        nppcc_budget_result=nppcc_budget_result,
    )

    # Step 6: Final notification (depends on file upload)
    etl_notification(upload_result)


if __name__ == "__main__":
    # Example configuration for local execution
    config_dict = {
        "ops": {
            "check_pcd_sftp_folder": {"config": {"job_template_file": "pcd_emtysftp_job.yaml"}},
            "check_pcd_shared_folder": {"config": {"job_template_file": "pcd_emtydir_job.yaml"}},
            "financial_expense": {"config": {"endpoint": "http://localhost:8080/api/financial_expense"}},
            "upcc_financial_reportingr": {"config": {"endpoint": "http://localhost:8080/api/upcc_financial_reporting"}},
            "chc_financial_reporting": {"config": {"endpoint": "http://localhost:8080/api/chc_financial_reporting"}},
            "pcn_financial_reporting": {"config": {"endpoint": "http://localhost:8080/api/pcn_financial_reporting"}},
            "nppcc_financial_reporting": {"config": {"endpoint": "http://localhost:8080/api/nppcc_financial_reporting"}},
            "fiscal_year_reporting_dates": {"config": {"endpoint": "http://localhost:8080/api/fiscal_year_reporting_dates"}},
            "upcc_primary_care_patient_services": {"config": {"endpoint": "http://localhost:8080/api/upcc_pcps"}},
            "chc_primary_care_patient_services": {"config": {"endpoint": "http://localhost:8080/api/chc_pcps"}},
            "practitioner_role_mapping": {"config": {"endpoint": "http://localhost:8080/api/practitioner_role_mapping"}},
            "status_tracker": {"config": {"endpoint": "http://localhost:8080/api/status_tracker"}},
            "hr_records": {"config": {"endpoint": "http://localhost:8080/api/hr_records"}},
            "provincial_risk_tracking": {"config": {"endpoint": "http://localhost:8080/api/provincial_risk_tracking"}},
            "decision_log": {"config": {"endpoint": "http://localhost:8080/api/decision_log"}},
            "ha_hierarchy": {"config": {"endpoint": "http://localhost:8080/api/ha_hierarchy"}},
            "uppc_budget": {"config": {"endpoint": "http://localhost:8080/api/upcc_budget"}},
            "chc_budget": {"config": {"endpoint": "http://localhost:8080/api/chc_budget"}},
            "pcn_budget": {"config": {"endpoint": "http://localhost:8080/api/pcn_budget"}},
            "nppcc_budget": {"config": {"endpoint": "http://localhost:8080/api/nppcc_budget"}},
            "pcd_file_upload": {"config": {"job_template_file": "pcd_job.yaml"}},
            "etl_notification": {"config": {"email_to": "admin@example.com", "email_from": "noreply@example.com"}},
        }
    }
    result = pcd_etl.execute_in_process(run_config=config_dict)
    print(f"Pipeline execution completed: {result.success}")