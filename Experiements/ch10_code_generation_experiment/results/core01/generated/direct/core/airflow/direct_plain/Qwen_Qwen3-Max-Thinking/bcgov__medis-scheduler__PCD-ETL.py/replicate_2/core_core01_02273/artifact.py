from datetime import datetime
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.http.operators.http import SimpleHttpOperator
from airflow.providers.cncf.kubernetes.operators.kubernetes_pod import KubernetesPodOperator
from airflow.operators.email import EmailOperator
from airflow.models import Variable

default_args = {
    'owner': 'bcgov',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 0,
}

with DAG(
    'pcd-etl',
    default_args=default_args,
    description='ETL pipeline for PCD data with multiple HTTP API calls and Kubernetes job',
    schedule_interval=None,
    start_date=datetime(2021, 1, 1),
    catchup=False,
    tags=['healthcare', 'ETL', 'PCD'],
) as dag:

    # Step 1: Check PCD SFTP Folder
    check_pcd_sftp_folder = KubernetesPodOperator(
        task_id='Check_PCD_SFTP_Folder',
        name='check-pcd-sftp-folder',
        namespace='default',
        job_template_file=Variable.get('pcd_emtysftp_job'),
        is_delete_operator_pod=True,
        get_logs=True,
    )

    # Step 2: Check PCD Shared Folder
    check_pcd_shared_folder = KubernetesPodOperator(
        task_id='Check_PCD_Shared_Folder',
        name='check-pcd-shared-folder',
        namespace='default',
        job_template_file=Variable.get('pcd_emtydir_job'),
        is_delete_operator_pod=True,
        get_logs=True,
    )

    # Step 3: Start_PCD_Extract_1 - placeholder as no mechanism specified; using dummy PythonOperator
    def start_pcd_extract_1_fn():
        pass

    start_pcd_extract_1 = PythonOperator(
        task_id='Start_PCD_Extract_1',
        python_callable=start_pcd_extract_1_fn,
    )

    # HTTP Request Tasks - Extract 1 Phase
    status_tracker = SimpleHttpOperator(
        task_id='Status_Tracker',
        method='GET',
        endpoint=Variable.get('pcd_status_tracker_url'),
        log_response=True,
    )

    financial_expense = SimpleHttpOperator(
        task_id='Financial_Expense',
        method='GET',
        endpoint=Variable.get('pcd_financial_expense_url'),
        log_response=True,
    )

    upcc_financial_reporting = SimpleHttpOperator(
        task_id='UPCC_Financial_Reportingr',
        method='GET',
        endpoint=Variable.get('pcd_upcc_financial_reporting_url'),
        log_response=True,
    )

    chc_financial_reporting = SimpleHttpOperator(
        task_id='CHC_Financial_reporting',
        method='GET',
        endpoint=Variable.get('pcd_chc_financial_reporting_url'),
        log_response=True,
    )

    pcn_financial_reporting = SimpleHttpOperator(
        task_id='PCN_Financial_Reporting',
        method='GET',
        endpoint=Variable.get('pcd_pcn_financial_reporting_url'),
        log_response=True,
    )

    nppcc_financial_reporting = SimpleHttpOperator(
        task_id='NPPCC_Financial_Reporting',
        method='GET',
        endpoint=Variable.get('pcd_nppcc_financial_reporting_url'),
        log_response=True,
    )

    fiscal_year_reporting_dates = SimpleHttpOperator(
        task_id='Fiscal_Year_Reporting_Dates',
        method='GET',
        endpoint=Variable.get('pcd_fiscal_year_reporting_dates_url'),
        log_response=True,
    )

    upcc_primary_care_patient_services = SimpleHttpOperator(
        task_id='UPCC_Primary_Care_Patient_Services',
        method='GET',
        endpoint=Variable.get('pcd_upcc_pcps_url'),
        log_response=True,
    )

    chc_primary_care_patient_services = SimpleHttpOperator(
        task_id='CHC_Primary_Care_Patient_Services',
        method='GET',
        endpoint=Variable.get('pcd_chc_pcps_url'),
        log_response=True,
    )

    practitioner_role_mapping = SimpleHttpOperator(
        task_id='Practitioner_Role_Mapping',
        method='GET',
        endpoint=Variable.get('pcd_practitioner_role_mapping_url'),
        log_response=True,
    )

    # Step 4: Start_PCD_Extract_2 - placeholder as no mechanism specified
    def start_pcd_extract_2_fn():
        pass

    start_pcd_extract_2 = PythonOperator(
        task_id='Start_PCD_Extract_2',
        python_callable=start_pcd_extract_2_fn,
    )

    # HTTP Request Tasks - Extract 2 Phase
    provincial_risk_tracking = SimpleHttpOperator(
        task_id='Provincial_Risk_Tracking',
        method='GET',
        endpoint=Variable.get('pcd_provincial_risk_tracking_url'),
        log_response=True,
    )

    decision_log = SimpleHttpOperator(
        task_id='Decision_Log',
        method='GET',
        endpoint=Variable.get('pcd_decision_log_url'),
        log_response=True,
    )

    ha_hierarchy = SimpleHttpOperator(
        task_id='HA_Hierarchy',
        method='GET',
        endpoint=Variable.get('pcd_ha_hierarchy_url'),
        log_response=True,
    )

    hr_records = SimpleHttpOperator(
        task_id='HR_Records',
        method='GET',
        endpoint=Variable.get('pcd_hr_records_url'),
        log_response=True,
    )

    uppc_budget = SimpleHttpOperator(
        task_id='UPPC_Budget',
        method='GET',
        endpoint=Variable.get('pcd_upcc_budget_url'),
        log_response=True,
    )

    chc_budget = SimpleHttpOperator(
        task_id='CHC_Budget',
        method='GET',
        endpoint=Variable.get('pcd_chc_budget_url'),
        log_response=True,
    )

    pcn_budget = SimpleHttpOperator(
        task_id='PCN_Budget',
        method='GET',
        endpoint=Variable.get('pcd_pcn_budget_url'),
        log_response=True,
    )

    nppcc_budget = SimpleHttpOperator(
        task_id='NPPCC_Budget',
        method='GET',
        endpoint=Variable.get('pcd_nppcc_budget_url'),
        log_response=True,
    )

    # Step 23: PCD file upload via Kubernetes job
    pcd_file_upload = KubernetesPodOperator(
        task_id='PCD_file_upload',
        name='pcd-file-upload',
        namespace='default',
        job_template_file=Variable.get('pcd_job'),
        is_delete_operator_pod=True,
        get_logs=True,
    )

    # Step 24: Email notification
    etl_notification = EmailOperator(
        task_id='ETL_Notification',
        to=Variable.get('pcd_notification_email', default_var='admin@example.com'),
        subject='PCD ETL Pipeline Completed',
        html_content='The PCD ETL pipeline has completed successfully.',
    )

    # Define dependencies

    # Initial checks
    check_pcd_sftp_folder >> check_pcd_shared_folder >> start_pcd_extract_1

    # Fan-out from Start_PCD_Extract_1
    start_pcd_extract_1 >> [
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

    # All Extract 1 tasks converge to Start_PCD_Extract_2
    [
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
    ] >> start_pcd_extract_2

    # Fan-out from Start_PCD_Extract_2
    start_pcd_extract_2 >> [
        provincial_risk_tracking,
        decision_log,
        ha_hierarchy,
        hr_records,
        uppc_budget,
        chc_budget,
        pcn_budget,
        nppcc_budget,
    ]

    # All Extract 2 tasks converge to PCD_file_upload
    [
        provincial_risk_tracking,
        decision_log,
        ha_hierarchy,
        hr_records,
        uppc_budget,
        chc_budget,
        pcn_budget,
        nppcc_budget,
    ] >> pcd_file_upload

    # Final notification
    pcd_file_upload >> etl_notification