from datetime import datetime
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.bash import BashOperator
from airflow.providers.cncf.kubernetes.operators.kubernetes_pod import KubernetesPodOperator
from airflow.providers.http.operators.http import SimpleHttpOperator
from airflow.providers.slack.operators.slack_webhook import SlackWebhookOperator
from airflow.providers.email.operators.email import EmailOperator
from airflow.sensors.filesystem import FileSensor
from airflow.sensors.python import PythonSensor
from airflow.utils.trigger_rule import TriggerRule
import requests
import json

default_args = {
    'owner': 'airflow',
    'start_date': datetime(2021, 1, 1),
    'retries': 1,
}

with DAG(
    'pcd-etl',
    default_args=default_args,
    schedule_interval=None,
    catchup=False,
    tags=['healthcare', 'etl'],
) as dag:

    def check_sftp_folder():
        # Placeholder for SFTP check logic
        return True

    check_pcd_sftp_folder = PythonOperator(
        task_id='Check_PCD_SFTP_Folder',
        python_callable=check_sftp_folder,
    )

    def check_shared_folder():
        # Placeholder for shared folder check logic
        return True

    check_pcd_shared_folder = PythonOperator(
        task_id='Check_PCD_Shared_Folder',
        python_callable=check_shared_folder,
    )

    start_pcd_extract_1 = BashOperator(
        task_id='Start_PCD_Extract_1',
        bash_command='echo "Starting PCD Extract Phase 1"',
    )

    financial_expense = SimpleHttpOperator(
        task_id='Financial_Expense',
        method='GET',
        endpoint='{{ var.value.pcd_financial_expense_url }}',
        http_conn_id='pcd_api',
    )

    upcc_financial_reporting = SimpleHttpOperator(
        task_id='UPCC_Financial_Reportingr',
        method='GET',
        endpoint='{{ var.value.pcd_upcc_financial_reporting_url }}',
        http_conn_id='pcd_api',
    )

    chc_financial_reporting = SimpleHttpOperator(
        task_id='CHC_Financial_reporting',
        method='GET',
        endpoint='{{ var.value.pcd_chc_financial_reporting_url }}',
        http_conn_id='pcd_api',
    )

    pcn_financial_reporting = SimpleHttpOperator(
        task_id='PCN_Financial_Reporting',
        method='GET',
        endpoint='{{ var.value.pcd_pcn_financial_reporting_url }}',
        http_conn_id='pcd_api',
    )

    nppcc_financial_reporting = SimpleHttpOperator(
        task_id='NPPCC_Financial_Reporting',
        method='GET',
        endpoint='{{ var.value.pcd_nppcc_financial_reporting_url }}',
        http_conn_id='pcd_api',
    )

    fiscal_year_reporting_dates = SimpleHttpOperator(
        task_id='Fiscal_Year_Reporting_Dates',
        method='GET',
        endpoint='{{ var.value.pcd_fiscal_year_reporting_dates_url }}',
        http_conn_id='pcd_api',
    )

    upcc_primary_care_patient_services = SimpleHttpOperator(
        task_id='UPCC_Primary_Care_Patient_Services',
        method='GET',
        endpoint='{{ var.value.pcd_upcc_pcps_url }}',
        http_conn_id='pcd_api',
    )

    chc_primary_care_patient_services = SimpleHttpOperator(
        task_id='CHC_Primary_Care_Patient_Services',
        method='GET',
        endpoint='{{ var.value.pcd_chc_pcps_url }}',
        http_conn_id='pcd_api',
    )

    practitioner_role_mapping = SimpleHttpOperator(
        task_id='Practitioner_Role_Mapping',
        method='GET',
        endpoint='{{ var.value.pcd_practitioner_role_mapping_url }}',
        http_conn_id='pcd_api',
    )

    status_tracker = SimpleHttpOperator(
        task_id='Status_Tracker',
        method='GET',
        endpoint='{{ var.value.pcd_status_tracker_url }}',
        http_conn_id='pcd_api',
    )

    start_pcd_extract_2 = BashOperator(
        task_id='Start_PCD_Extract_2',
        bash_command='echo "Starting PCD Extract Phase 2"',
    )

    hr_records = SimpleHttpOperator(
        task_id='HR_Records',
        method='GET',
        endpoint='{{ var.value.pcd_hr_records_url }}',
        http_conn_id='pcd_api',
    )

    provincial_risk_tracking = SimpleHttpOperator(
        task_id='Provincial_Risk_Tracking',
        method='GET',
        endpoint='{{ var.value.pcd_provincial_risk_tracking_url }}',
        http_conn_id='pcd_api',
    )

    decision_log = SimpleHttpOperator(
        task_id='Decision_Log',
        method='GET',
        endpoint='{{ var.value.pcd_decision_log_url }}',
        http_conn_id='pcd_api',
    )

    ha_hierarchy = SimpleHttpOperator(
        task_id='HA_Hierarchy',
        method='GET',
        endpoint='{{ var.value.pcd_ha_hierarchy_url }}',
        http_conn_id='pcd_api',
    )

    upcc_budget = SimpleHttpOperator(
        task_id='UPPC_Budget',
        method='GET',
        endpoint='{{ var.value.pcd_upcc_budget_url }}',
        http_conn_id='pcd_api',
    )

    chc_budget = SimpleHttpOperator(
        task_id='CHC_Budget',
        method='GET',
        endpoint='{{ var.value.pcd_chc_budget_url }}',
        http_conn_id='pcd_api',
    )

    pcn_budget = SimpleHttpOperator(
        task_id='PCN_Budget',
        method='GET',
        endpoint='{{ var.value.pcd_pcn_budget_url }}',
        http_conn_id='pcd_api',
    )

    nppcc_budget = SimpleHttpOperator(
        task_id='NPPCC_Budget',
        method='GET',
        endpoint='{{ var.value.pcd_nppcc_budget_url }}',
        http_conn_id='pcd_api',
    )

    pcd_file_upload = KubernetesPodOperator(
        task_id='PCD_file_upload',
        namespace='default',
        image='ubuntu:20.04',
        cmds=['bash', '-c'],
        arguments=['echo "Processing PCD files"'],
        name='pcd-file-upload',
    )

    def send_notification(**context):
        # Placeholder for notification logic
        print("ETL Notification Sent")

    etl_notification = PythonOperator(
        task_id='ETL_Notification',
        python_callable=send_notification,
        trigger_rule=TriggerRule.ALL_DONE,
    )

    # Define dependencies
    check_pcd_sftp_folder >> check_pcd_shared_folder
    check_pcd_shared_folder >> start_pcd_extract_1
    start_pcd_extract_1 >> [status_tracker, financial_expense, upcc_financial_reporting, chc_financial_reporting, pcn_financial_reporting, nppcc_financial_reporting, fiscal_year_reporting_dates, upcc_primary_care_patient_services, chc_primary_care_patient_services, practitioner_role_mapping]
    [status_tracker, financial_expense, upcc_financial_reporting, chc_financial_reporting, pcn_financial_reporting, nppcc_financial_reporting, fiscal_year_reporting_dates, upcc_primary_care_patient_services, chc_primary_care_patient_services, practitioner_role_mapping] >> start_pcd_extract_2
    start_pcd_extract_2 >> [provincial_risk_tracking, decision_log, ha_hierarchy, hr_records, upcc_budget, chc_budget, pcn_budget, nppcc_budget]
    [provincial_risk_tracking, decision_log, ha_hierarchy, hr_records, upcc_budget, chc_budget, pcn_budget, nppcc_budget] >> pcd_file_upload
    pcd_file_upload >> etl_notification