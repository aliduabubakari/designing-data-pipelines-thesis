from datetime import datetime
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.bash import BashOperator
from airflow.providers.cncf.kubernetes.operators.kubernetes_pod import KubernetesPodOperator
from airflow.providers.http.operators.http import SimpleHttpOperator
from airflow.providers.smtp.operators.smtp import SmtpOperator
from airflow.models import Variable
import requests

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
    tags=['healthcare'],
) as dag:

    def check_pcd_sftp_folder():
        # Placeholder for SFTP check logic
        pass

    def check_pcd_shared_folder():
        # Placeholder for shared folder check logic
        pass

    def start_pcd_extract_1():
        # Placeholder for first phase extraction logic
        pass

    def start_pcd_extract_2():
        # Placeholder for second phase extraction logic
        pass

    def send_etl_notification(**context):
        # Placeholder for email notification logic
        pass

    check_pcd_sftp_folder_task = PythonOperator(
        task_id='Check_PCD_SFTP_Folder',
        python_callable=check_pcd_sftp_folder,
    )

    check_pcd_shared_folder_task = PythonOperator(
        task_id='Check_PCD_Shared_Folder',
        python_callable=check_pcd_shared_folder,
    )

    start_pcd_extract_1_task = PythonOperator(
        task_id='Start_PCD_Extract_1',
        python_callable=start_pcd_extract_1,
    )

    financial_expense_task = SimpleHttpOperator(
        task_id='Financial_Expense',
        method='GET',
        endpoint=Variable.get('pcd_financial_expense_url'),
    )

    upcc_financial_reporting_task = SimpleHttpOperator(
        task_id='UPCC_Financial_Reportingr',
        method='GET',
        endpoint=Variable.get('pcd_upcc_financial_reporting_url'),
    )

    chc_financial_reporting_task = SimpleHttpOperator(
        task_id='CHC_Financial_reporting',
        method='GET',
        endpoint=Variable.get('pcd_chc_financial_reporting_url'),
    )

    pcn_financial_reporting_task = SimpleHttpOperator(
        task_id='PCN_Financial_Reporting',
        method='GET',
        endpoint=Variable.get('pcd_pcn_financial_reporting_url'),
    )

    nppcc_financial_reporting_task = SimpleHttpOperator(
        task_id='NPPCC_Financial_Reporting',
        method='GET',
        endpoint=Variable.get('pcd_nppcc_financial_reporting_url'),
    )

    fiscal_year_reporting_dates_task = SimpleHttpOperator(
        task_id='Fiscal_Year_Reporting_Dates',
        method='GET',
        endpoint=Variable.get('pcd_fiscal_year_reporting_dates_url'),
    )

    upcc_primary_care_patient_services_task = SimpleHttpOperator(
        task_id='UPCC_Primary_Care_Patient_Services',
        method='GET',
        endpoint=Variable.get('pcd_upcc_pcps_url'),
    )

    chc_primary_care_patient_services_task = SimpleHttpOperator(
        task_id='CHC_Primary_Care_Patient_Services',
        method='GET',
        endpoint=Variable.get('pcd_chc_pcps_url'),
    )

    practitioner_role_mapping_task = SimpleHttpOperator(
        task_id='Practitioner_Role_Mapping',
        method='GET',
        endpoint=Variable.get('pcd_practitioner_role_mapping_url'),
    )

    status_tracker_task = SimpleHttpOperator(
        task_id='Status_Tracker',
        method='GET',
        endpoint=Variable.get('pcd_status_tracker_url'),
    )

    start_pcd_extract_2_task = PythonOperator(
        task_id='Start_PCD_Extract_2',
        python_callable=start_pcd_extract_2,
    )

    hr_records_task = SimpleHttpOperator(
        task_id='HR_Records',
        method='GET',
        endpoint=Variable.get('pcd_hr_records_url'),
    )

    provincial_risk_tracking_task = SimpleHttpOperator(
        task_id='Provincial_Risk_Tracking',
        method='GET',
        endpoint=Variable.get('pcd_provincial_risk_tracking_url'),
    )

    decision_log_task = SimpleHttpOperator(
        task_id='Decision_Log',
        method='GET',
        endpoint=Variable.get('pcd_decision_log_url'),
    )

    ha_hierarchy_task = SimpleHttpOperator(
        task_id='HA_Hierarchy',
        method='GET',
        endpoint=Variable.get('pcd_ha_hierarchy_url'),
    )

    uppc_budget_task = SimpleHttpOperator(
        task_id='UPPC_Budget',
        method='GET',
        endpoint=Variable.get('pcd_upcc_budget_url'),
    )

    chc_budget_task = SimpleHttpOperator(
        task_id='CHC_Budget',
        method='GET',
        endpoint=Variable.get('pcd_chc_budget_url'),
    )

    pcn_budget_task = SimpleHttpOperator(
        task_id='PCN_Budget',
        method='GET',
        endpoint=Variable.get('pcd_pcn_budget_url'),
    )

    nppcc_budget_task = SimpleHttpOperator(
        task_id='NPPCC_Budget',
        method='GET',
        endpoint=Variable.get('pcd_nppcc_budget_url'),
    )

    pcd_file_upload_task = KubernetesPodOperator(
        task_id='PCD_file_upload',
        name='pcd_file_upload',
        image='appropriate/container:image',
        cmds=['sh', '-c'],
        arguments=['echo "Running PCD file upload job"'],
    )

    etl_notification_task = PythonOperator(
        task_id='ETL_Notification',
        python_callable=send_etl_notification,
        trigger_rule='all_done',
    )

    check_pcd_sftp_folder_task >> check_pcd_shared_folder_task
    check_pcd_shared_folder_task >> start_pcd_extract_1_task
    start_pcd_extract_1_task >> [
        status_tracker_task,
        financial_expense_task,
        upcc_financial_reporting_task,
        chc_financial_reporting_task,
        pcn_financial_reporting_task,
        nppcc_financial_reporting_task,
        fiscal_year_reporting_dates_task,
        upcc_primary_care_patient_services_task,
        chc_primary_care_patient_services_task,
        practitioner_role_mapping_task
    ]
    [
        status_tracker_task,
        financial_expense_task,
        upcc_financial_reporting_task,
        chc_financial_reporting_task,
        pcn_financial_reporting_task,
        nppcc_financial_reporting_task,
        fiscal_year_reporting_dates_task,
        upcc_primary_care_patient_services_task,
        chc_primary_care_patient_services_task,
        practitioner_role_mapping_task
    ] >> start_pcd_extract_2_task
    start_pcd_extract_2_task >> [
        provincial_risk_tracking_task,
        decision_log_task,
        ha_hierarchy_task,
        hr_records_task,
        uppc_budget_task,
        chc_budget_task,
        pcn_budget_task,
        nppcc_budget_task
    ]
    [
        provincial_risk_tracking_task,
        decision_log_task,
        ha_hierarchy_task,
        hr_records_task,
        uppc_budget_task,
        chc_budget_task,
        pcn_budget_task,
        nppcc_budget_task
    ] >> pcd_file_upload_task
    pcd_file_upload_task >> etl_notification_task