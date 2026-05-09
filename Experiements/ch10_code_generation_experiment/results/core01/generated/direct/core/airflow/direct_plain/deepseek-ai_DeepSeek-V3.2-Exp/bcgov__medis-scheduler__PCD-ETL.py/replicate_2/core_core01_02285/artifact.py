import datetime
import json
from typing import Any, Dict

from airflow import DAG
from airflow.decorators import task
from airflow.exceptions import AirflowSkipException
from airflow.models.baseoperator import chain
from airflow.operators.python import PythonOperator
from airflow.providers.cncf.kubernetes.operators.kubernetes_pod import KubernetesPodOperator
from airflow.providers.http.operators.http import SimpleHttpOperator
from airflow.providers.http.sensors.http import HttpSensor
from airflow.providers.smtp.operators.smtp import SmtpOperator
from airflow.utils.email import send_email
from airflow.utils.trigger_rule import TriggerRule

default_args = {
    "owner": "airflow",
    "depends_on_past": False,
    "email_on_failure": False,
    "email_on_retry": False,
    "retries": 1,
    "retry_delay": datetime.timedelta(minutes=5),
}

with DAG(
    dag_id="bcgov__medis-scheduler__PCD-ETL",
    default_args=default_args,
    description="ETL pipeline for PCD data with multiple HTTP API calls and Kubernetes job, ending with email notification",
    schedule_interval=None,
    start_date=datetime.datetime(2021, 1, 1, 0, 0, 0),
    catchup=False,
    tags=["healthcare", "pcd", "etl"],
) as dag:

    @task(task_id="check_pcd_sftp_folder")
    def check_pcd_sftp_folder(**kwargs) -> None:
        """
        Check PCD SFTP folder for data availability.
        This is a placeholder for actual SFTP check logic.
        In a real scenario, you might use SFTPHook or a custom sensor.
        """
        # Placeholder: Assume data is available
        # In production, implement actual SFTP check
        print("Checking PCD SFTP folder...")
        # If no data, raise AirflowSkipException to skip downstream tasks
        # raise AirflowSkipException("No data in SFTP folder")

    @task(task_id="check_pcd_shared_folder")
    def check_pcd_shared_folder(**kwargs) -> None:
        """
        Check PCD shared folder for data availability.
        This is a placeholder for actual filesystem check logic.
        """
        print("Checking PCD shared folder...")
        # Placeholder: Assume data is available
        # If no data, raise AirflowSkipException

    @task(task_id="start_pcd_extract_1")
    def start_pcd_extract_1(**kwargs) -> Dict[str, Any]:
        """
        Start first phase of PCD data extraction.
        This could trigger an external process or set up initial state.
        """
        print("Starting PCD Extract Phase 1")
        # Return some context if needed for downstream tasks
        return {"phase": 1, "timestamp": datetime.datetime.now().isoformat()}

    @task(task_id="start_pcd_extract_2")
    def start_pcd_extract_2(**kwargs) -> Dict[str, Any]:
        """
        Start second phase of PCD data extraction.
        """
        print("Starting PCD Extract Phase 2")
        return {"phase": 2, "timestamp": datetime.datetime.now().isoformat()}

    def make_http_operator(task_id: str, endpoint_var: str) -> SimpleHttpOperator:
        """
        Helper to create HTTP operators with common configuration.
        """
        return SimpleHttpOperator(
            task_id=task_id,
            method="GET",
            http_conn_id="pcd_api",  # Assumes connection ID 'pcd_api' is set in Airflow
            endpoint=f"{{{{ var.value.{endpoint_var} }}}}",
            response_check=lambda response: response.status_code == 200,
            log_response=True,
        )

    # HTTP extraction tasks for Phase 1
    financial_expense = make_http_operator("financial_expense", "pcd_financial_expense_url")
    upcc_financial_reporting = make_http_operator("upcc_financial_reporting", "pcd_upcc_financial_reporting_url")
    chc_financial_reporting = make_http_operator("chc_financial_reporting", "pcd_chc_financial_reporting_url")
    pcn_financial_reporting = make_http_operator("pcn_financial_reporting", "pcd_pcn_financial_reporting_url")
    nppcc_financial_reporting = make_http_operator("nppcc_financial_reporting", "pcd_nppcc_financial_reporting_url")
    fiscal_year_reporting_dates = make_http_operator("fiscal_year_reporting_dates", "pcd_fiscal_year_reporting_dates_url")
    upcc_primary_care_patient_services = make_http_operator("upcc_primary_care_patient_services", "pcd_upcc_pcps_url")
    chc_primary_care_patient_services = make_http_operator("chc_primary_care_patient_services", "pcd_chc_pcps_url")
    practitioner_role_mapping = make_http_operator("practitioner_role_mapping", "pcd_practitioner_role_mapping_url")
    status_tracker = make_http_operator("status_tracker", "pcd_status_tracker_url")

    # HTTP extraction tasks for Phase 2
    hr_records = make_http_operator("hr_records", "pcd_hr_records_url")
    provincial_risk_tracking = make_http_operator("provincial_risk_tracking", "pcd_provincial_risk_tracking_url")
    decision_log = make_http_operator("decision_log", "pcd_decision_log_url")
    ha_hierarchy = make_http_operator("ha_hierarchy", "pcd_ha_hierarchy_url")
    uppc_budget = make_http_operator("uppc_budget", "pcd_upcc_budget_url")
    chc_budget = make_http_operator("chc_budget", "pcd_chc_budget_url")
    pcn_budget = make_http_operator("pcn_budget", "pcd_pcn_budget_url")
    nppcc_budget = make_http_operator("nppcc_budget", "pcd_nppcc_budget_url")

    # Kubernetes job tasks
    pcd_file_upload = KubernetesPodOperator(
        task_id="pcd_file_upload",
        name="pcd-file-upload",
        namespace="default",
        image="appropriate/container:latest",  # Placeholder image; replace with actual
        cmds=["sh", "-c"],
        arguments=["echo 'Running PCD file upload job'"],
        env_vars={
            "JOB_TEMPLATE_FILE": "{{ var.value.pcd_job }}",
        },
        get_logs=True,
        is_delete_operator_pod=True,
    )

    @task(task_id="etl_notification", trigger_rule=TriggerRule.ALL_DONE)
    def etl_notification(**kwargs) -> None:
        """
        Send email notification based on pipeline execution results.
        """
        ti = kwargs["ti"]
        dag_run = kwargs["dag_run"]
        
        subject = f"PCD ETL Pipeline {dag_run.run_id} - "
        if dag_run.get_task_instance("pcd_file_upload").state == "success":
            subject += "SUCCESS"
            html_content = """
            <h3>PCD ETL Pipeline Completed Successfully</h3>
            <p>All extraction tasks and file upload have completed.</p>
            """
        else:
            subject += "FAILURE"
            html_content = """
            <h3>PCD ETL Pipeline Failed</h3>
            <p>One or more tasks failed. Check Airflow logs for details.</p>
            """
        
        send_email(
            to=["recipient@example.com"],  # Replace with actual recipient
            subject=subject,
            html_content=html_content,
        )
        print("Notification email sent.")

    # Set up dependencies
    sftp_check = check_pcd_sftp_folder()
    shared_check = check_pcd_shared_folder()
    extract_1 = start_pcd_extract_1()
    extract_2 = start_pcd_extract_2()
    notification = etl_notification()

    # Phase 1 dependencies
    sftp_check >> shared_check
    shared_check >> extract_1
    
    # Fan-out: extract_1 triggers all Phase 1 HTTP extractions
    phase1_tasks = [
        status_tracker,
        financial_expense,
        upcc_financial_reporting,
        chc_financial_reporting,
        pcn_financial_reporting,
        nppcc_financial_reporting,
        fiscal_year_reporting_dates,
        upcc_primary_care_patient_services,
        chc_primary_care_patient_services,
        practitioner_role_mapping,
    ]
    extract_1 >> phase1_tasks
    
    # Fan-in: all Phase 1 tasks complete before extract_2
    phase1_tasks >> extract_2
    
    # Phase 2 dependencies
    phase2_tasks = [
        provincial_risk_tracking,
        decision_log,
        ha_hierarchy,
        hr_records,
        uppc_budget,
        chc_budget,
        pcn_budget,
        nppcc_budget,
    ]
    extract_2 >> phase2_tasks
    
    # All Phase 2 tasks complete before file upload
    phase2_tasks >> pcd_file_upload
    
    # File upload triggers notification
    pcd_file_upload >> notification