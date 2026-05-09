import json
from datetime import datetime, timedelta
from airflow import DAG
from airflow.decorators import task
from airflow.operators.python import PythonOperator, BranchPythonOperator
from airflow.operators.dummy import DummyOperator
from airflow.providers.cncf.kubernetes.operators.kubernetes_pod import KubernetesPodOperator
from airflow.providers.http.operators.http import SimpleHttpOperator
from airflow.providers.smtp.operators.smtp import SmtpOperator
from airflow.sensors.filesystem import FileSensor
from airflow.sensors.external_task import ExternalTaskSensor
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

with DAG(
    dag_id='bcgov__medis-scheduler__PCD-ETL',
    default_args=default_args,
    description='ETL pipeline for PCD data with multiple HTTP API calls and Kubernetes job, ending with email notification',
    schedule_interval=None,
    start_date=datetime(2021, 1, 1),
    catchup=False,
    tags=['healthcare', 'pcd', 'etl'],
) as dag:

    # Helper function to get variable with fallback
    def get_var(var_name, default=None):
        try:
            return Variable.get(var_name)
        except KeyError:
            return default

    # Step 1: Check_PCD_SFTP_Folder
    check_pcd_sftp_folder = KubernetesPodOperator(
        task_id='check_pcd_sftp_folder',
        name='check-pcd-sftp-folder',
        namespace='default',
        image='appropriate/curl:latest',
        cmds=['sh', '-c'],
        arguments=[f'echo "Checking SFTP folder using job template: {get_var("pcd_emtysftp_job", "default-sftp-job")}"'],
        labels={'app': 'pcd-etl'},
        get_logs=True,
        is_delete_operator_pod=True,
    )

    # Step 2: Check_PCD_Shared_Folder
    check_pcd_shared_folder = KubernetesPodOperator(
        task_id='check_pcd_shared_folder',
        name='check-pcd-shared-folder',
        namespace='default',
        image='appropriate/curl:latest',
        cmds=['sh', '-c'],
        arguments=[f'echo "Checking shared folder using job template: {get_var("pcd_emtydir_job", "default-dir-job")}"'],
        labels={'app': 'pcd-etl'},
        get_logs=True,
        is_delete_operator_pod=True,
    )

    # Step 3: Start_PCD_Extract_1 (Unknown mechanism, using DummyOperator as placeholder)
    start_pcd_extract_1 = DummyOperator(
        task_id='start_pcd_extract_1',
    )

    # Step 4: Start_PCD_Extract_2 (Unknown mechanism, using DummyOperator as placeholder)
    start_pcd_extract_2 = DummyOperator(
        task_id='start_pcd_extract_2',
    )

    # Step 5: Financial_Expense
    financial_expense = SimpleHttpOperator(
        task_id='financial_expense',
        method='GET',
        http_conn_id='pcd_api',
        endpoint=get_var('pcd_financial_expense_url', '/financial-expense'),
        response_check=lambda response: response.status_code == 200,
        log_response=True,
    )

    # Step 6: UPCC_Financial_Reportingr
    upcc_financial_reporting = SimpleHttpOperator(
        task_id='upcc_financial_reporting',
        method='GET',
        http_conn_id='pcd_api',
        endpoint=get_var('pcd_upcc_financial_reporting_url', '/upcc-financial-reporting'),
        response_check=lambda response: response.status_code == 200,
        log_response=True,
    )

    # Step 7: CHC_Financial_reporting
    chc_financial_reporting = SimpleHttpOperator(
        task_id='chc_financial_reporting',
        method='GET',
        http_conn_id='pcd_api',
        endpoint=get_var('pcd_chc_financial_reporting_url', '/chc-financial-reporting'),
        response_check=lambda response: response.status_code == 200,
        log_response=True,
    )

    # Step 8: PCN_Financial_Reporting
    pcn_financial_reporting = SimpleHttpOperator(
        task_id='pcn_financial_reporting',
        method='GET',
        http_conn_id='pcd_api',
        endpoint=get_var('pcd_pcn_financial_reporting_url', '/pcn-financial-reporting'),
        response_check=lambda response: response.status_code == 200,
        log_response=True,
    )

    # Step 9: NPPCC_Financial_Reporting
    nppcc_financial_reporting = SimpleHttpOperator(
        task_id='nppcc_financial_reporting',
        method='GET',
        http_conn_id='pcd_api',
        endpoint=get_var('pcd_nppcc_financial_reporting_url', '/nppcc-financial-reporting'),
        response_check=lambda response: response.status_code == 200,
        log_response=True,
    )

    # Step 10: Fiscal_Year_Reporting_Dates
    fiscal_year_reporting_dates = SimpleHttpOperator(
        task_id='fiscal_year_reporting_dates',
        method='GET',
        http_conn_id='pcd_api',
        endpoint=get_var('pcd_fiscal_year_reporting_dates_url', '/fiscal-year-reporting-dates'),
        response_check=lambda response: response.status_code == 200,
        log_response=True,
    )

    # Step 11: UPCC_Primary_Care_Patient_Services
    upcc_primary_care_patient_services = SimpleHttpOperator(
        task_id='upcc_primary_care_patient_services',
        method='GET',
        http_conn_id='pcd_api',
        endpoint=get_var('pcd_upcc_pcps_url', '/upcc-pcps'),
        response_check=lambda response: response.status_code == 200,
        log_response=True,
    )

    # Step 12: CHC_Primary_Care_Patient_Services
    chc_primary_care_patient_services = SimpleHttpOperator(
        task_id='chc_primary_care_patient_services',
        method='GET',
        http_conn_id='pcd_api',
        endpoint=get_var('pcd_chc_pcps_url', '/chc-pcps'),
        response_check=lambda response: response.status_code == 200,
        log_response=True,
    )

    # Step 13: Practitioner_Role_Mapping
    practitioner_role_mapping = SimpleHttpOperator(
        task_id='practitioner_role_mapping',
        method='GET',
        http_conn_id='pcd_api',
        endpoint=get_var('pcd_practitioner_role_mapping_url', '/practitioner-role-mapping'),
        response_check=lambda response: response.status_code == 200,
        log_response=True,
    )

    # Step 14: Status_Tracker
    status_tracker = SimpleHttpOperator(
        task_id='status_tracker',
        method='GET',
        http_conn_id='pcd_api',
        endpoint=get_var('pcd_status_tracker_url', '/status-tracker'),
        response_check=lambda response: response.status_code == 200,
        log_response=True,
    )

    # Step 15: HR_Records
    hr_records = SimpleHttpOperator(
        task_id='hr_records',
        method='GET',
        http_conn_id='pcd_api',
        endpoint=get_var('pcd_hr_records_url', '/hr-records'),
        response_check=lambda response: response.status_code == 200,
        log_response=True,
    )

    # Step 16: Provincial_Risk_Tracking
    provincial_risk_tracking = SimpleHttpOperator(
        task_id='provincial_risk_tracking',
        method='GET',
        http_conn_id='pcd_api',
        endpoint=get_var('pcd_provincial_risk_tracking_url', '/provincial-risk-tracking'),
        response_check=lambda response: response.status_code == 200,
        log_response=True,
    )

    # Step 17: Decision_Log
    decision_log = SimpleHttpOperator(
        task_id='decision_log',
        method='GET',
        http_conn_id='pcd_api',
        endpoint=get_var('pcd_decision_log_url', '/decision-log'),
        response_check=lambda response: response.status_code == 200,
        log_response=True,
    )

    # Step 18: HA_Hierarchy
    ha_hierarchy = SimpleHttpOperator(
        task_id='ha_hierarchy',
        method='GET',
        http_conn_id='pcd_api',
        endpoint=get_var('pcd_ha_hierarchy_url', '/ha-hierarchy'),
        response_check=lambda response: response.status_code == 200,
        log_response=True,
    )

    # Step 19: UPPC_Budget
    uppc_budget = SimpleHttpOperator(
        task_id='uppc_budget',
        method='GET',
        http_conn_id='pcd_api',
        endpoint=get_var('pcd_upcc_budget_url', '/upcc-budget'),
        response_check=lambda response: response.status_code == 200,
        log_response=True,
    )

    # Step 20: CHC_Budget
    chc_budget = SimpleHttpOperator(
        task_id='chc_budget',
        method='GET',
        http_conn_id='pcd_api',
        endpoint=get_var('pcd_chc_budget_url', '/chc-budget'),
        response_check=lambda response: response.status_code == 200,
        log_response=True,
    )

    # Step 21: PCN_Budget
    pcn_budget = SimpleHttpOperator(
        task_id='pcn_budget',
        method='GET',
        http_conn_id='pcd_api',
        endpoint=get_var('pcd_pcn_budget_url', '/pcn-budget'),
        response_check=lambda response: response.status_code == 200,
        log_response=True,
    )

    # Step 22: NPPCC_Budget
    nppcc_budget = SimpleHttpOperator(
        task_id='nppcc_budget',
        method='GET',
        http_conn_id='pcd_api',
        endpoint=get_var('pcd_nppcc_budget_url', '/nppcc-budget'),
        response_check=lambda response: response.status_code == 200,
        log_response=True,
    )

    # Step 23: PCD_file_upload
    pcd_file_upload = KubernetesPodOperator(
        task_id='pcd_file_upload',
        name='pcd-file-upload',
        namespace='default',
        image='appropriate/curl:latest',
        cmds=['sh', '-c'],
        arguments=[f'echo "Uploading and processing PCD files using job template: {get_var("pcd_job", "default-pcd-job")}"'],
        labels={'app': 'pcd-etl'},
        get_logs=True,
        is_delete_operator_pod=True,
    )

    # Step 24: ETL_Notification
    etl_notification = SmtpOperator(
        task_id='etl_notification',
        to=get_var('notification_email_to', 'admin@example.com'),
        subject='PCD ETL Pipeline {{ ds }} - {{ task_instance.state }}',
        html_content="""
        <h3>PCD ETL Pipeline Notification</h3>
        <p>Execution date: {{ ds }}</p>
        <p>Status: {{ task_instance.state }}</p>
        <p>Pipeline: bcgov__medis-scheduler__PCD-ETL</p>
        """,
        smtp_conn_id='smtp_default',
        trigger_rule=TriggerRule.ALL_DONE,
    )

    # Define dependencies based on the control flow
    check_pcd_sftp_folder >> check_pcd_shared_folder
    check_pcd_shared_folder >> start_pcd_extract_1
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
    pcd_file_upload >> etl_notification