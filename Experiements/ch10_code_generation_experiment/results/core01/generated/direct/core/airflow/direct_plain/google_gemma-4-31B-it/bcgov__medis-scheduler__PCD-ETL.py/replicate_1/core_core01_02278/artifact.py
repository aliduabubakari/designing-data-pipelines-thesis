from datetime import datetime
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.cncf.kubernetes.operators.kubernetes_pod import KubernetesPodOperator
from airflow.providers.http.operators.http import SimpleHttpOperator
from airflow.operators.email import EmailOperator
from airflow.models import Variable

def _start_extract_dummy():
    """Dummy function for extraction phase markers"""
    print("Starting extraction phase...")

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'email_on_failure': True,
    'email_on_retry': False,
    'retries': 1,
}

with DAG(
    dag_id='bcgov__medis-scheduler__PCD-ETL',
    name='pcd-etl',
    default_args=default_args,
    description='ETL pipeline for PCD data with multiple HTTP API calls and Kubernetes job',
    schedule_interval=None,
    start_date=datetime(2021, 1, 1),
    catchup=False,
    tags=['healthcare', 'pcd', 'etl'],
) as dag:

    # 1. Check PCD SFTP Folder
    check_pcd_sftp_folder = KubernetesPodOperator(
        task_id='Check_PCD_SFTP_Folder',
        name='check-pcd-sftp-folder',
        image=Variable.get("pcd_emtysftp_job", default_var="pcd-checker-image:latest"),
        # In a real scenario, the job_template_file would be mapped to a configmap or command
        cmds=["sh", "-c"],
        arguments=[f"echo 'Running job template {Variable.get('pcd_emtysftp_job', 'default')}'"],
        is_delete_operator_pod=True,
    )

    # 2. Check PCD Shared Folder
    check_pcd_shared_folder = KubernetesPodOperator(
        task_id='Check_PCD_Shared_Folder',
        name='check-pcd-shared-folder',
        image=Variable.get("pcd_emtydir_job", default_var="pcd-checker-image:latest"),
        cmds=["sh", "-c"],
        arguments=[f"echo 'Running job template {Variable.get('pcd_emtydir_job', 'default')}'"],
        is_delete_operator_pod=True,
    )

    # 3. Start PCD Extract 1 (Marker)
    start_pcd_extract_1 = PythonOperator(
        task_id='Start_PCD_Extract_1',
        python_callable=_start_extract_dummy,
    )

    # Phase 1 HTTP Extractions
    # Using a helper to create SimpleHttpOperators to reduce redundancy
    def create_http_task(task_id, var_key):
        return SimpleHttpOperator(
            task_id=task_id,
            http_conn_id='pcd_api',
            endpoint=Variable.get(var_key),
            method='GET',
            response_check=lambda response: response.status_code == 200,
        )

    status_tracker = create_http_task('Status_Tracker', 'pcd_status_tracker_url')
    financial_expense = create_http_task('Financial_Expense', 'pcd_financial_expense_url')
    upcc_financial_reporting = create_http_task('UPCC_Financial_Reportingr', 'pcd_upcc_financial_reporting_url')
    chc_financial_reporting = create_http_task('CHC_Financial_reporting', 'pcd_chc_financial_reporting_url')
    pcn_financial_reporting = create_http_task('PCN_Financial_Reporting', 'pcd_pcn_financial_reporting_url')
    nppcc_financial_reporting = create_http_task('NPPCC_Financial_Reporting', 'pcd_nppcc_financial_reporting_url')
    fiscal_year_reporting_dates = create_http_task('Fiscal_Year_Reporting_Dates', 'pcd_fiscal_year_reporting_dates_url')
    upcc_pcps = create_http_task('UPCC_Primary_Care_Patient_Services', 'pcd_upcc_pcps_url')
    chc_pcps = create_http_task('CHC_Primary_Care_Patient_Services', 'pcd_chc_pcps_url')
    practitioner_role_mapping = create_http_task('Practitioner_Role_Mapping', 'pcd_practitioner_role_mapping_url')

    # 4. Start PCD Extract 2 (Marker)
    start_pcd_extract_2 = PythonOperator(
        task_id='Start_PCD_Extract_2',
        python_callable=_start_extract_dummy,
    )

    # Phase 2 HTTP Extractions
    provincial_risk_tracking = create_http_task('Provincial_Risk_Tracking', 'pcd_provincial_risk_tracking_url')
    decision_log = create_http_task('Decision_Log', 'pcd_decision_log_url')
    ha_hierarchy = create_http_task('HA_Hierarchy', 'pcd_ha_hierarchy_url')
    hr_records = create_http_task('HR_Records', 'pcd_hr_records_url')
    uppc_budget = create_http_task('UPPC_Budget', 'pcd_upcc_budget_url')
    chc_budget = create_http_task('CHC_Budget', 'pcd_chc_budget_url')
    pcn_budget = create_http_task('PCN_Budget', 'pcd_pcn_budget_url')
    nppcc_budget = create_http_task('NPPCC_Budget', 'pcd_nppcc_budget_url')

    # 23. PCD File Upload (K8s Job)
    pcd_file_upload = KubernetesPodOperator(
        task_id='PCD_file_upload',
        name='pcd-file-upload',
        image=Variable.get("pcd_job", default_var="pcd-upload-image:latest"),
        cmds=["sh", "-c"],
        arguments=[f"echo 'Processing upload with template {Variable.get('pcd_job', 'default')}'"],
        is_delete_operator_pod=True,
    )

    # 24. ETL Notification
    etl_notification = EmailOperator(
        task_id='ETL_Notification',
        to='pcd_admin@example.com',
        subject='PCD ETL Pipeline Status',
        html_content='The PCD ETL pipeline has completed its execution.',
    )

    # Define Dependencies
    check_pcd_sftp_folder >> check_pcd_shared_folder >> start_pcd_extract_1

    # Fan-out 1
    phase1_tasks = [
        status_tracker, financial_expense, upcc_financial_reporting, 
        chc_financial_reporting, pcn_financial_reporting, nppcc_financial_reporting, 
        fiscal_year_reporting_dates, upcc_pcps, chc_pcps, practitioner_role_mapping
    ]
    start_pcd_extract_1 >> phase1_tasks >> start_pcd_extract_2

    # Fan-out 2
    phase2_tasks = [
        provincial_risk_tracking, decision_log, ha_hierarchy, 
        hr_records, uppc_budget, chc_budget, pcn_budget, nppcc_budget
    ]
    start_pcd_extract_2 >> phase2_tasks >> pcd_file_upload >> etl_notification