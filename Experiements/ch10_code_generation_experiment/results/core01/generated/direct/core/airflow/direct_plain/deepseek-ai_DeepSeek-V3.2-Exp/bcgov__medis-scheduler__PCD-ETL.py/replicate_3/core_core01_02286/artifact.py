import json
from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator, BranchPythonOperator
from airflow.operators.dummy import DummyOperator
from airflow.providers.http.operators.http import SimpleHttpOperator
from airflow.providers.cncf.kubernetes.operators.kubernetes_pod import KubernetesPodOperator
from airflow.providers.smtp.operators.smtp import SmtpOperator
from airflow.models import Variable
from airflow.utils.trigger_rule import TriggerRule

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

def check_sftp_folder():
    # Placeholder for SFTP folder check logic
    # In a real scenario, this might use SFTPHook or a custom sensor
    print("Checking PCD SFTP folder...")
    return True

def check_shared_folder():
    # Placeholder for shared folder check logic
    print("Checking PCD shared folder...")
    return True

def start_pcd_extract_1():
    print("Starting PCD Extract Phase 1")
    return True

def start_pcd_extract_2():
    print("Starting PCD Extract Phase 2")
    return True

def send_etl_notification(**context):
    dag_run = context['dag_run']
    task_instances = dag_run.get_task_instances()
    failed_tasks = [ti for ti in task_instances if ti.state == 'failed']
    if failed_tasks:
        subject = f"PCD ETL Pipeline Failed"
        body = f"The PCD ETL pipeline failed. Failed tasks: {[ti.task_id for ti in failed_tasks]}"
    else:
        subject = f"PCD ETL Pipeline Succeeded"
        body = f"The PCD ETL pipeline completed successfully."
    # This would typically be sent via email using SmtpOperator or similar
    print(f"Notification: {subject}\n{body}")
    # For actual email, you would configure SMTP and use SmtpOperator
    # For simplicity, we log it.

with DAG(
    dag_id='bcgov__medis-scheduler__PCD-ETL',
    default_args=default_args,
    description='ETL pipeline for PCD data with multiple HTTP API calls and Kubernetes job',
    schedule_interval=None,
    start_date=datetime(2021, 1, 1),
    catchup=False,
    tags=['healthcare', 'pcd', 'etl'],
) as dag:

    # Initial checks
    check_pcd_sftp_folder = PythonOperator(
        task_id='Check_PCD_SFTP_Folder',
        python_callable=check_sftp_folder,
    )

    check_pcd_shared_folder = PythonOperator(
        task_id='Check_PCD_Shared_Folder',
        python_callable=check_shared_folder,
    )

    start_pcd_extract_1_task = PythonOperator(
        task_id='Start_PCD_Extract_1',
        python_callable=start_pcd_extract_1,
    )

    # HTTP API extraction tasks (Phase 1)
    financial_expense = SimpleHttpOperator(
        task_id='Financial_Expense',
        method='GET',
        http_conn_id='pcd_api',
        endpoint='{{ var.value.pcd_financial_expense_url }}',
        response_check=lambda response: response.status_code == 200,
        log_response=True,
    )

    upcc_financial_reporting = SimpleHttpOperator(
        task_id='UPCC_Financial_Reportingr',
        method='GET',
        http_conn_id='pcd_api',
        endpoint='{{ var.value.pcd_upcc_financial_reporting_url }}',
        response_check=lambda response: response.status_code == 200,
        log_response=True,
    )

    chc_financial_reporting = SimpleHttpOperator(
        task_id='CHC_Financial_reporting',
        method='GET',
        http_conn_id='pcd_api',
        endpoint='{{ var.value.pcd_chc_financial_reporting_url }}',
        response_check=lambda response: response.status_code == 200,
        log_response=True,
    )

    pcn_financial_reporting = SimpleHttpOperator(
        task_id='PCN_Financial_Reporting',
        method='GET',
        http_conn_id='pcd_api',
        endpoint='{{ var.value.pcd_pcn_financial_reporting_url }}',
        response_check=lambda response: response.status_code == 200,
        log_response=True,
    )

    nppcc_financial_reporting = SimpleHttpOperator(
        task_id='NPPCC_Financial_Reporting',
        method='GET',
        http_conn_id='pcd_api',
        endpoint='{{ var.value.pcd_nppcc_financial_reporting_url }}',
        response_check=lambda response: response.status_code == 200,
        log_response=True,
    )

    fiscal_year_reporting_dates = SimpleHttpOperator(
        task_id='Fiscal_Year_Reporting_Dates',
        method='GET',
        http_conn_id='pcd_api',
        endpoint='{{ var.value.pcd_fiscal_year_reporting_dates_url }}',
        response_check=lambda response: response.status_code == 200,
        log_response=True,
    )

    upcc_primary_care_patient_services = SimpleHttpOperator(
        task_id='UPCC_Primary_Care_Patient_Services',
        method='GET',
        http_conn_id='pcd_api',
        endpoint='{{ var.value.pcd_upcc_pcps_url }}',
        response_check=lambda response: response.status_code == 200,
        log_response=True,
    )

    chc_primary_care_patient_services = SimpleHttpOperator(
        task_id='CHC_Primary_Care_Patient_Services',
        method='GET',
        http_conn_id='pcd_api',
        endpoint='{{ var.value.pcd_chc_pcps_url }}',
        response_check=lambda response: response.status_code == 200,
        log_response=True,
    )

    practitioner_role_mapping = SimpleHttpOperator(
        task_id='Practitioner_Role_Mapping',
        method='GET',
        http_conn_id='pcd_api',
        endpoint='{{ var.value.pcd_practitioner_role_mapping_url }}',
        response_check=lambda response: response.status_code == 200,
        log_response=True,
    )

    status_tracker = SimpleHttpOperator(
        task_id='Status_Tracker',
        method='GET',
        http_conn_id='pcd_api',
        endpoint='{{ var.value.pcd_status_tracker_url }}',
        response_check=lambda response: response.status_code == 200,
        log_response=True,
    )

    start_pcd_extract_2_task = PythonOperator(
        task_id='Start_PCD_Extract_2',
        python_callable=start_pcd_extract_2,
    )

    # HTTP API extraction tasks (Phase 2)
    provincial_risk_tracking = SimpleHttpOperator(
        task_id='Provincial_Risk_Tracking',
        method='GET',
        http_conn_id='pcd_api',
        endpoint='{{ var.value.pcd_provincial_risk_tracking_url }}',
        response_check=lambda response: response.status_code == 200,
        log_response=True,
    )

    decision_log = SimpleHttpOperator(
        task_id='Decision_Log',
        method='GET',
        http_conn_id='pcd_api',
        endpoint='{{ var.value.pcd_decision_log_url }}',
        response_check=lambda response: response.status_code == 200,
        log_response=True,
    )

    ha_hierarchy = SimpleHttpOperator(
        task_id='HA_Hierarchy',
        method='GET',
        http_conn_id='pcd_api',
        endpoint='{{ var.value.pcd_ha_hierarchy_url }}',
        response_check=lambda response: response.status_code == 200,
        log_response=True,
    )

    hr_records = SimpleHttpOperator(
        task_id='HR_Records',
        method='GET',
        http_conn_id='pcd_api',
        endpoint='{{ var.value.pcd_hr_records_url }}',
        response_check=lambda response: response.status_code == 200,
        log_response=True,
    )

    uppc_budget = SimpleHttpOperator(
        task_id='UPPC_Budget',
        method='GET',
        http_conn_id='pcd_api',
        endpoint='{{ var.value.pcd_upcc_budget_url }}',
        response_check=lambda response: response.status_code == 200,
        log_response=True,
    )

    chc_budget = SimpleHttpOperator(
        task_id='CHC_Budget',
        method='GET',
        http_conn_id='pcd_api',
        endpoint='{{ var.value.pcd_chc_budget_url }}',
        response_check=lambda response: response.status_code == 200,
        log_response=True,
    )

    pcn_budget = SimpleHttpOperator(
        task_id='PCN_Budget',
        method='GET',
        http_conn_id='pcd_api',
        endpoint='{{ var.value.pcd_pcn_budget_url }}',
        response_check=lambda response: response.status_code == 200,
        log_response=True,
    )

    nppcc_budget = SimpleHttpOperator(
        task_id='NPPCC_Budget',
        method='GET',
        http_conn_id='pcd_api',
        endpoint='{{ var.value.pcd_nppcc_budget_url }}',
        response_check=lambda response: response.status_code == 200,
        log_response=True,
    )

    # Kubernetes job for file upload
    pcd_file_upload = KubernetesPodOperator(
        task_id='PCD_file_upload',
        namespace='default',
        image='appropriate/container:tag',  # Replace with actual image
        cmds=['sh', '-c'],
        arguments=['echo "Running PCD file upload job"'],
        name='pcd-file-upload',
        is_delete_operator_pod=True,
        in_cluster=True,  # Assuming running within K8s cluster
        get_logs=True,
    )

    # Notification task
    etl_notification = PythonOperator(
        task_id='ETL_Notification',
        python_callable=send_etl_notification,
        trigger_rule=TriggerRule.ALL_DONE,
    )

    # Define dependencies
    check_pcd_sftp_folder >> check_pcd_shared_folder >> start_pcd_extract_1_task

    start_pcd_extract_1_task >> [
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
    ] >> start_pcd_extract_2_task

    start_pcd_extract_2_task >> [
        provincial_risk_tracking,
        decision_log,
        ha_hierarchy,
        hr_records,
        uppc_budget,
        chc_budget,
        pcn_budget,
        nppcc_budget,
    ] >> pcd_file_upload

    pcd_file_upload >> etl_notification