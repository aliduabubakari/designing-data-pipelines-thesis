from airflow import DAG
from datetime import datetime, timedelta
from airflow.operators.python import PythonOperator
from airflow.providers.cncf.kubernetes.operators.pod import KubernetesPodOperator
from airflow.providers.smtp.operators.email import EmailOperator
import requests
import logging

logger = logging.getLogger(__name__)


def run_kubernetes_job_template(**kwargs):
    logger.info("Executing Kubernetes job template placeholder.")
    # In production, mount the job template via configMap/secret and use KubeJobOperator or mount to pod
    pass


def call_pcd_api(endpoint, **kwargs):
    logger.info(f"Calling PCD API endpoint: {endpoint}")
    try:
        response = requests.get(endpoint, timeout=60)
        response.raise_for_status()
        logger.info(f"Successfully retrieved data from {endpoint}")
    except requests.RequestException as e:
        logger.error(f"HTTP request failed for {endpoint}: {e}")
        raise


def run_unknown_step(**kwargs):
    logger.info("Executing unknown mechanism step (placeholder for orchestration logic).")
    pass


default_args = {
    "owner": "airflow",
    "depends_on_past": False,
    "email_on_failure": False,
    "email_on_retry": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
}

with DAG(
    dag_id="bcgov__medis-scheduler__PCD-ETL",
    default_args=default_args,
    description="ETL pipeline for PCD data with multiple HTTP API calls and Kubernetes job, ending with email notification",
    schedule_interval=None,
    start_date=datetime(2021, 1, 1),
    catchup=False,
    tags=["healthcare", "etl", "pcd"],
) as dag:

    check_sftp = KubernetesPodOperator(
        task_id="Check_PCD_SFTP_Folder",
        name="check_pcd_sftp",
        namespace="default",
        image="busybox:latest",
        cmds=["sh", "-c", "echo 'Checking PCD SFTP folder'; exit 0"],
        do_xcom_push=False,
        config_file=None,
        env_vars={"JOB_TEMPLATE": "{{ var.value.pcd_emtysftp_job }}"},
    )

    check_shared = KubernetesPodOperator(
        task_id="Check_PCD_Shared_Folder",
        name="check_pcd_shared",
        namespace="default",
        image="busybox:latest",
        cmds=["sh", "-c", "echo 'Checking PCD shared folder'; exit 0"],
        do_xcom_push=False,
        config_file=None,
        env_vars={"JOB_TEMPLATE": "{{ var.value.pcd_emtydir_job }}"},
    )

    start_extract_1 = PythonOperator(
        task_id="Start_PCD_Extract_1",
        python_callable=run_unknown_step,
    )

    status_tracker = PythonOperator(
        task_id="Status_Tracker",
        python_callable=call_pcd_api,
        op_kwargs={"endpoint": "{{ var.value.pcd_status_tracker_url }}"},
    )

    financial_expense = PythonOperator(
        task_id="Financial_Expense",
        python_callable=call_pcd_api,
        op_kwargs={"endpoint": "{{ var.value.pcd_financial_expense_url }}"},
    )

    upcc_financial = PythonOperator(
        task_id="UPCC_Financial_Reportingr",
        python_callable=call_pcd_api,
        op_kwargs={"endpoint": "{{ var.value.pcd_upcc_financial_reporting_url }}"},
    )

    chc_financial = PythonOperator(
        task_id="CHC_Financial_reporting",
        python_callable=call_pcd_api,
        op_kwargs={"endpoint": "{{ var.value.pcd_chc_financial_reporting_url }}"},
    )

    pcn_financial = PythonOperator(
        task_id="PCN_Financial_Reporting",
        python_callable=call_pcd_api,
        op_kwargs={"endpoint": "{{ var.value.pcd_pcn_financial_reporting_url }}"},
    )

    nppcc_financial = PythonOperator(
        task_id="NPPCC_Financial_Reporting",
        python_callable=call_pcd_api,
        op_kwargs={"endpoint": "{{ var.value.pcd_nppcc_financial_reporting_url }}"},
    )

    fiscal_year = PythonOperator(
        task_id="Fiscal_Year_Reporting_Dates",
        python_callable=call_pcd_api,
        op_kwargs={"endpoint": "{{ var.value.pcd_fiscal_year_reporting_dates_url }}"},
    )

    upcc_pcps = PythonOperator(
        task_id="UPCC_Primary_Care_Patient_Services",
        python_callable=call_pcd_api,
        op_kwargs={"endpoint": "{{ var.value.pcd_upcc_pcps_url }}"},
    )

    chc_pcps = PythonOperator(
        task_id="CHC_Primary_Care_Patient_Services",
        python_callable=call_pcd_api,
        op_kwargs={"endpoint": "{{ var.value.pcd_chc_pcps_url }}"},
    )

    practitioner_role = PythonOperator(
        task_id="Practitioner_Role_Mapping",
        python_callable=call_pcd_api,
        op_kwargs={"endpoint": "{{ var.value.pcd_practitioner_role_mapping_url }}"},
    )

    start_extract_2 = PythonOperator(
        task_id="Start_PCD_Extract_2",
        python_callable=run_unknown_step,
    )

    provincial_risk = PythonOperator(
        task_id="Provincial_Risk_Tracking",
        python_callable=call_pcd_api,
        op_kwargs={"endpoint": "{{ var.value.pcd_provincial_risk_tracking_url }}"},
    )

    decision_log = PythonOperator(
        task_id="Decision_Log",
        python_callable=call_pcd_api,
        op_kwargs={"endpoint": "{{ var.value.pcd_decision_log_url }}"},
    )

    ha_hierarchy = PythonOperator(
        task_id="HA_Hierarchy",
        python_callable=call_pcd_api,
        op_kwargs={"endpoint": "{{ var.value.pcd_ha_hierarchy_url }}"},
    )

    hr_records = PythonOperator(
        task_id="HR_Records",
        python_callable=call_pcd_api,
        op_kwargs={"endpoint": "{{ var.value.pcd_hr_records_url }}"},
    )

    upcc_budget = PythonOperator(
        task_id="UPPC_Budget",
        python_callable=call_pcd_api,
        op_kwargs={"endpoint": "{{ var.value.pcd_upcc_budget_url }}"},
    )

    chc_budget = PythonOperator(
        task_id="CHC_Budget",
        python_callable=call_pcd_api,
        op_kwargs={"endpoint": "{{ var.value.pcd_chc_budget_url }}"},
    )

    pcn_budget = PythonOperator(
        task_id="PCN_Budget",
        python_callable=call_pcd_api,
        op_kwargs={"endpoint": "{{ var.value.pcd_pcn_budget_url }}"},
    )

    nppcc_budget = PythonOperator(
        task_id="NPPCC_Budget",
        python_callable=call_pcd_api,
        op_kwargs={"endpoint": "{{ var.value.pcd_nppcc_budget_url }}"},
    )

    pcd_file_upload = KubernetesPodOperator(
        task_id="PCD_file_upload",
        name="pcd_file_upload",
        namespace="default",
        image="busybox:latest",
        cmds=["sh", "-c", "echo 'Uploading and processing PCD files'; exit 0"],
        do_xcom_push=False,
        config_file=None,
        env_vars={"JOB_TEMPLATE": "{{ var.value.pcd_job }}"},
    )

    etl_notification = EmailOperator(
        task_id="ETL_Notification",
        to="admin@example.com",
        subject="PCD ETL Pipeline Execution Result",
        html_content="<p>PCD ETL pipeline has completed successfully.</p>",
        mime_type="html",
        smtp_conn="email_default",
    )

    check_sftp >> check_shared >> start_extract_1
    start_extract_1 >> [
        status_tracker,
        financial_expense,
        upcc_financial,
        chc_financial,
        pcn_financial,
        nppcc_financial,
        fiscal_year,
        upcc_pcps,
        chc_pcps,
        practitioner_role,
    ]
    [
        status_tracker,
        financial_expense,
        upcc_financial,
        chc_financial,
        pcn_financial,
        nppcc_financial,
        fiscal_year,
        upcc_pcps,
        chc_pcps,
        practitioner_role,
    ] >> start_extract_2
    start_extract_2 >> [
        provincial_risk,
        decision_log,
        ha_hierarchy,
        hr_records,
        upcc_budget,
        chc_budget,
        pcn_budget,
        nppcc_budget,
    ]
    [
        provincial_risk,
        decision_log,
        ha_hierarchy,
        hr_records,
        upcc_budget,
        chc_budget,
        pcn_budget,
        nppcc_budget,
    ] >> pcd_file_upload
    pcd_file_upload >> etl_notification