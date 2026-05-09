from datetime import datetime
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.cncf.kubernetes.operators.kubernetes_pod import KubernetesPodOperator
from airflow.providers.http.operators.http import SimpleHttpOperator
from airflow.operators.email import EmailOperator
from airflow.models import Variable

# Default arguments for the DAG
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
        image=Variable.get("pcd_emtysftp_job", default_var="pcd-sftp-checker:latest"),
        # In a real scenario, the job_template_file would be used to configure the pod
        # Here we map the mechanism 'kubernetes_job' to KubernetesPodOperator
        is_delete_operator_pod=True,
    )

    # 2. Check PCD Shared Folder
    check_pcd_shared_folder = KubernetesPodOperator(
        task_id='Check_PCD_Shared_Folder',
        name='check-pcd-shared-folder',
        image=Variable.get("pcd_emtydir_job", default_var="pcd-dir-checker:latest"),
        is_delete_operator_pod=True,
    )

    # 3. Start PCD Extract 1 (Mechanism unknown -> using PythonOperator as a marker/trigger)
    start_pcd_extract_1 = PythonOperator(
        task_id='Start_PCD_Extract_1',
        python_callable=lambda: print("Starting Phase 1 Extraction"),
    )

    # HTTP Extraction Tasks - Phase 1
    # We use SimpleHttpOperator for 'http_request' mechanism
    # Assuming a base connection 'pcd_api_conn' is defined in Airflow
    http_conn_id = 'pcd_api_conn'

    status_tracker = SimpleHttpOperator(
        task_id='Status_Tracker',
        http_conn_id=http_conn_id,
        endpoint=Variable.get("pcd_status_tracker_url", default_var="/status_tracker"),
        method='GET',
    )

    financial_expense = SimpleHttpOperator(
        task_id='Financial_Expense',
        http_conn_id=http_conn_id,
        endpoint=Variable.get("pcd_financial_expense_url", default_var="/financial_expense"),
        method='GET',
    )

    upcc_financial_reporting = SimpleHttpOperator(
        task_id='UPCC_Financial_Reportingr',
        http_conn_id=http_conn_id,
        endpoint=Variable.get("pcd_upcc_financial_reporting_url", default_var="/upcc_financial"),
        method='GET',
    )

    chc_financial_reporting = SimpleHttpOperator(
        task_id='CHC_Financial_reporting',
        http_conn_id=http_conn_id,
        endpoint=Variable.get("pcd_chc_financial_reporting_url", default_var="/chc_financial"),
        method='GET',
    )

    pcn_financial_reporting = SimpleHttpOperator(
        task_id='PCN_Financial_Reporting',
        http_conn_id=http_conn_id,
        endpoint=Variable.get("pcd_pcn_financial_reporting_url", default_var="/pcn_financial"),
        method='GET',
    )

    nppcc_financial_reporting = SimpleHttpOperator(
        task_id='NPPCC_Financial_Reporting',
        http_conn_id=http_conn_id,
        endpoint=Variable.get("pcd_nppcc_financial_reporting_url", default_var="/nppcc_financial"),
        method='GET',
    )

    fiscal_year_reporting_dates = SimpleHttpOperator(
        task_id='Fiscal_Year_Reporting_Dates',
        http_conn_id=http_conn_id,
        endpoint=Variable.get("pcd_fiscal_year_reporting_dates_url", default_var="/fiscal_dates"),
        method='GET',
    )

    upcc_pcps = SimpleHttpOperator(
        task_id='UPCC_Primary_Care_Patient_Services',
        http_conn_id=http_conn_id,
        endpoint=Variable.get("pcd_upcc_pcps_url", default_var="/upcc_pcps"),
        method='GET',
    )

    chc_pcps = SimpleHttpOperator(
        task_id='CHC_Primary_Care_Patient_Services',
        http_conn_id=http_conn_id,
        endpoint=Variable.get("pcd_chc_pcps_url", default_var="/chc_pcps"),
        method='GET',
    )

    practitioner_role_mapping = SimpleHttpOperator(
        task_id='Practitioner_Role_Mapping',
        http_conn_id=http_conn_id,
        endpoint=Variable.get("pcd_practitioner_role_mapping_url", default_var="/practitioner_mapping"),
        method='GET',
    )

    # 4. Start PCD Extract 2 (Mechanism unknown -> using PythonOperator as a marker/trigger)
    start_pcd_extract_2 = PythonOperator(
        task_id='Start_PCD_Extract_2',
        python_callable=lambda: print("Starting Phase 2 Extraction"),
    )

    # HTTP Extraction Tasks - Phase 2
    provincial_risk_tracking = SimpleHttpOperator(
        task_id='Provincial_Risk_Tracking',
        http_conn_id=http_conn_id,
        endpoint=Variable.get("pcd_provincial_risk_tracking_url", default_var="/provincial_risk"),
        method='GET',
    )

    decision_log = SimpleHttpOperator(
        task_id='Decision_Log',
        http_conn_id=http_conn_id,
        endpoint=Variable.get("pcd_decision_log_url", default_var="/decision_log"),
        method='GET',
    )

    ha_hierarchy = SimpleHttpOperator(
        task_id='HA_Hierarchy',
        http_conn_id=http_conn_id,
        endpoint=Variable.get("pcd_ha_hierarchy_url", default_var="/ha_hierarchy"),
        method='GET',
    )

    hr_records = SimpleHttpOperator(
        task_id='HR_Records',
        http_conn_id=http_conn_id,
        endpoint=Variable.get("pcd_hr_records_url", default_var="/hr_records"),
        method='GET',
    )

    uppc_budget = SimpleHttpOperator(
        task_id='UPPC_Budget',
        http_conn_id=http_conn_id,
        endpoint=Variable.get("pcd_upcc_budget_url", default_var="/upcc_budget"),
        method='GET',
    )

    chc_budget = SimpleHttpOperator(
        task_id='CHC_Budget',
        http_conn_id=http_conn_id,
        endpoint=Variable.get("pcd_chc_budget_url", default_var="/chc_budget"),
        method='GET',
    )

    pcn_budget = SimpleHttpOperator(
        task_id='PCN_Budget',
        http_conn_id=http_conn_id,
        endpoint=Variable.get("pcd_pcn_budget_url", default_var="/pcn_budget"),
        method='GET',
    )

    nppcc_budget = SimpleHttpOperator(
        task_id='NPPCC_Budget',
        http_conn_id=http_conn_id,
        endpoint=Variable.get("pcd_nppcc_budget_url", default_var="/nppcc_budget"),
        method='GET',
    )

    # 23. PCD File Upload
    pcd_file_upload = KubernetesPodOperator(
        task_id='PCD_file_upload',
        name='pcd-file-upload',
        image=Variable.get("pcd_job", default_var="pcd-uploader:latest"),
        is_delete_operator_pod=True,
    )

    # 24. ETL Notification
    etl_notification = EmailOperator(
        task_id='ETL_Notification',
        to='admin@example.com',
        subject='PCD ETL Pipeline Status',
        html_content='The PCD ETL pipeline has completed its execution.',
    )

    # Define Dependencies
    check_pcd_sftp_folder >> check_pcd_shared_folder >> start_pcd_extract_1

    # Fan-out Phase 1
    phase1_tasks = [
        status_tracker, financial_expense, upcc_financial_reporting,
        chc_financial_reporting, pcn_financial_reporting, nppcc_financial_reporting,
        fiscal_year_reporting_dates, upcc_pcps, chc_pcps, practitioner_role_mapping
    ]
    start_pcd_extract_1 >> phase1_tasks

    # Fan-in to Phase 2
    phase1_tasks >> start_pcd_extract_2

    # Fan-out Phase 2
    phase2_tasks = [
        provincial_risk_tracking, decision_log, ha_hierarchy,
        hr_records, uppc_budget, chc_budget, pcn_budget, nppcc_budget
    ]
    start_pcd_extract_2 >> phase2_tasks

    # Fan-in to Upload and Notification
    phase2_tasks >> pcd_file_upload >> etl_notification