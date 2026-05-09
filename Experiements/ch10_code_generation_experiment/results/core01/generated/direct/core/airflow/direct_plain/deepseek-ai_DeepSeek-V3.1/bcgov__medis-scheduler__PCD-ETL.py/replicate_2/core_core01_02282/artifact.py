import json
from datetime import datetime
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.bash import BashOperator
from airflow.providers.cncf.kubernetes.operators.kubernetes_pod import KubernetesPodOperator
from airflow.providers.http.operators.http import SimpleHttpOperator
from airflow.providers.http.sensors.http import HttpSensor
from airflow.providers.slack.operators.slack_webhook import SlackWebhookOperator
from airflow.providers.email.operators.email import EmailOperator
from airflow.models import Variable

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'start_date': datetime(2021, 1, 1),
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
}

def send_notification(**context):
    # Placeholder for notification logic; adjust as needed
    task_instance = context['ti']
    dag_run = context['dag_run']
    # Example: Send email or log
    print(f"ETL Notification: DAG {dag_run.dag_id} completed with state {task_instance.state}")

with DAG(
    'pcd-etl',
    default_args=default_args,
    description='ETL pipeline for PCD data',
    schedule_interval=None,
    catchup=False,
    tags=['healthcare', 'etl'],
) as dag:

    check_pcd_sftp_folder = KubernetesPodOperator(
        task_id='Check_PCD_SFTP_Folder',
        name='check-pcd-sftp-folder',
        namespace='default',
        image='appropriate/curl:latest',
        cmds=['sh', '-c'],
        arguments=[f"curl -X GET {Variable.get('pcd_emtysftp_job', default_var='')}"],
        get_logs=True,
    )

    check_pcd_shared_folder = KubernetesPodOperator(
        task_id='Check_PCD_Shared_Folder',
        name='check-pcd-shared-folder',
        namespace='default',
        image='appropriate/curl:latest',
        cmds=['sh', '-c'],
        arguments=[f"curl -X GET {Variable.get('pcd_emtydir_job', default_var='')}"],
        get_logs=True,
    )

    start_pcd_extract_1 = BashOperator(
        task_id='Start_PCD_Extract_1',
        bash_command='echo "Starting first phase of PCD data extraction"',
    )

    financial_expense = SimpleHttpOperator(
        task_id='Financial_Expense',
        method='GET',
        endpoint=Variable.get('pcd_financial_expense_url', default_var=''),
        http_conn_id='http_default',
        response_check=lambda response: response.status_code == 200,
    )

    upcc_financial_reporting = SimpleHttpOperator(
        task_id='UPCC_Financial_Reportingr',
        method='GET',
        endpoint=Variable.get('pcd_upcc_financial_reporting_url', default_var=''),
        http_conn_id='http_default',
        response_check=lambda response: response.status_code == 200,
    )

    chc_financial_reporting = SimpleHttpOperator(
        task_id='CHC_Financial_reporting',
        method='GET',
        endpoint=Variable.get('pcd_chc_financial_reporting_url', default_var=''),
        http_conn_id='http_default',
        response_check=lambda response: response.status_code == 200,
    )

    pcn_financial_reporting = SimpleHttpOperator(
        task_id='PCN_Financial_Reporting',
        method='GET',
        endpoint=Variable.get('pcd_pcn_financial_reporting_url', default_var=''),
        http_conn_id='http_default',
        response_check=lambda response: response.status_code == 200,
    )

    nppcc_financial_reporting = SimpleHttpOperator(
        task_id='NPPCC_Financial_Reporting',
        method='GET',
        endpoint=Variable.get('pcd_nppcc_financial_reporting_url', default_var=''),
        http_conn_id='http_default',
        response_check=lambda response: response.status_code == 200,
    )

    fiscal_year_reporting_dates = SimpleHttpOperator(
        task_id='Fiscal_Year_Reporting_Dates',
        method='GET',
        endpoint=Variable.get('pcd_fiscal_year_reporting_dates_url', default_var=''),
        http_conn_id='http_default',
        response_check=lambda response: response.status_code == 200,
    )

    upcc_primary_care_patient_services = SimpleHttpOperator(
        task_id='UPCC_Primary_Care_Patient_Services',
        method='GET',
        endpoint=Variable.get('pcd_upcc_pcps_url', default_var=''),
        http_conn_id='http_default',
        response_check=lambda response: response.status_code == 200,
    )

    chc_primary_care_patient_services = SimpleHttpOperator(
        task_id='CHC_Primary_Care_Patient_Services',
        method='GET',
        endpoint=Variable.get('pcd_chc_pcps_url', default_var=''),
        http_conn_id='http_default',
        response_check=lambda response: response.status_code == 200,
    )

    practitioner_role_mapping = SimpleHttpOperator(
        task_id='Practitioner_Role_Mapping',
        method='GET',
        endpoint=Variable.get('pcd_practitioner_role_mapping_url', default_var=''),
        http_conn_id='http_default',
        response_check=lambda response: response.status_code == 200,
    )

    status_tracker = SimpleHttpOperator(
        task_id='Status_Tracker',
        method='GET',
        endpoint=Variable.get('pcd_status_tracker_url', default_var=''),
        http_conn_id='http_default',
        response_check=lambda response: response.status_code == 200,
    )

    hr_records = SimpleHttpOperator(
        task_id='HR_Records',
        method='GET',
        endpoint=Variable.get('pcd_hr_records_url', default_var=''),
        http_conn_id='http_default',
        response_check=lambda response: response.status_code == 200,
    )

    provincial_risk_tracking = SimpleHttpOperator(
        task_id='Provincial_Risk_Tracking',
        method='GET',
        endpoint=Variable.get('pcd_provincial_risk_tracking_url', default_var=''),
        http_conn_id='http_default',
        response_check=lambda response: response.status_code == 200,
    )

    decision_log = SimpleHttpOperator(
        task_id='Decision_Log',
        method='GET',
        endpoint=Variable.get('pcd_decision_log_url', default_var=''),
        http_conn_id='http_default',
        response_check=lambda response: response.status_code == 200,
    )

    ha_hierarchy = SimpleHttpOperator(
        task_id='HA_Hierarchy',
        method='GET',
        endpoint=Variable.get('pcd_ha_hierarchy_url', default_var=''),
        http_conn_id='http_default',
        response_check=lambda response: response.status_code == 200,
    )

    uppc_budget = SimpleHttpOperator(
        task_id='UPPC_Budget',
        method='GET',
        endpoint=Variable.get('pcd_upcc_budget_url', default_var=''),
        http_conn_id='http_default',
        response_check=lambda response: response.status_code == 200,
    )

    chc_budget = SimpleHttpOperator(
        task_id='CHC_Budget',
        method='GET',
        endpoint=Variable.get('pcd_chc_budget_url', default_var=''),
        http_conn_id='http_default',
        response_check=lambda response: response.status_code == 200,
    )

    pcn_budget = SimpleHttpOperator(
        task_id='PCN_Budget',
        method='GET',
        endpoint=Variable.get('pcd_pcn_budget_url', default_var=''),
        http_conn_id='http_default',
        response_check=lambda response: response.status_code == 200,
    )

    nppcc_budget = SimpleHttpOperator(
        task_id='NPPCC_Budget',
        method='GET',
        endpoint=Variable.get('pcd_nppcc_budget_url', default_var=''),
        http_conn_id='http_default',
        response_check=lambda response: response.status_code == 200,
    )

    start_pcd_extract_2 = BashOperator(
        task_id='Start_PCD_Extract_2',
        bash_command='echo "Starting second phase of PCD data extraction"',
    )

    pcd_file_upload = KubernetesPodOperator(
        task_id='PCD_file_upload',
        name='pcd-file-upload',
        namespace='default',
        image='appropriate/curl:latest',
        cmds=['sh', '-c'],
        arguments=[f"curl -X POST {Variable.get('pcd_job', default_var='')}"],
        get_logs=True,
    )

    etl_notification = PythonOperator(
        task_id='ETL_Notification',
        python_callable=send_notification,
        provide_context=True,
    )

    # Define dependencies
    check_pcd_sftp_folder >> check_pcd_shared_folder
    check_pcd_shared_folder >> start_pcd_extract_1
    start_pcd_extract_1 >> [status_tracker, financial_expense, upcc_financial_reporting, chc_financial_reporting, pcn_financial_reporting, nppcc_financial_reporting, fiscal_year_reporting_dates, upcc_primary_care_patient_services, chc_primary_care_patient_services, practitioner_role_mapping]
    [status_tracker, financial_expense, upcc_financial_reporting, chc_financial_reporting, pcn_financial_reporting, nppcc_financial_reporting, fiscal_year_reporting_dates, upcc_primary_care_patient_services, chc_primary_care_patient_services, practitioner_role_mapping] >> start_pcd_extract_2
    start_pcd_extract_2 >> [provincial_risk_tracking, decision_log, ha_hierarchy, hr_records, uppc_budget, chc_budget, pcn_budget, nppcc_budget]
    [provincial_risk_tracking, decision_log, ha_hierarchy, hr_records, uppc_budget, chc_budget, pcn_budget, nppcc_budget] >> pcd_file_upload
    pcd_file_upload >> etl_notification