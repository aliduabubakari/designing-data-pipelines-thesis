from datetime import datetime
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.http.operators.http import SimpleHttpOperator
from airflow.providers.cncf.kubernetes.operators.kubernetes_pod import KubernetesPodOperator
from airflow.operators.empty import EmptyOperator
from airflow.operators.email import EmailOperator

# Default arguments for the DAG
default_args = {
    'owner': 'healthcare',
    'depends_on_past': False,
    'start_date': datetime(2021, 1, 1),
    'email_on_failure': True,
    'email_on_retry': False,
    'retries': 1,
}

def dummy_task_func(task_id):
    """Placeholder for 'unknown' mechanism tasks."""
    print(f"Executing {task_id}")

with DAG(
    dag_id='bcgov__medis-scheduler__PCD-ETL.py',
    default_args=default_args,
    description='ETL pipeline for PCD data with multiple HTTP API calls and Kubernetes job',
    schedule_interval=None,
    catchup=False,
    tags=['healthcare', 'pcd', 'etl'],
) as dag:

    # 1. Check_PCD_SFTP_Folder (Mechanism: kubernetes_job)
    check_pcd_sftp_folder = KubernetesPodOperator(
        task_id='Check_PCD_SFTP_Folder',
        name='check-pcd-sftp',
        image='busybox',  # Default image
        cmds=["/bin/sh", "-c"],
        arguments=["echo checking sftp"],
        # In a real scenario, the template would be applied to the pod spec
        # Here we simulate the requirement via a comment or specific config if available
    )

    # 2. Check_PCD_Shared_Folder (Mechanism: kubernetes_job)
    check_pcd_shared_folder = KubernetesPodOperator(
        task_id='Check_PCD_Shared_Folder',
        name='check-pcd-shared',
        image='busybox',
        cmds=["/bin/sh", "-c"],
        arguments=["echo checking shared folder"],
    )

    # 3. Start_PCD_Extract_1 (Mechanism: unknown -> EmptyOperator/Python)
    start_pcd_extract_1 = PythonOperator(
        task_id='Start_PCD_Extract_1',
        python_callable=dummy_task_func,
        op_args=['Start_PCD_Extract_1'],
    )

    # --- Phase 1 HTTP Requests ---
    status_tracker = SimpleHttpOperator(
        task_id='Status_Tracker',
        http_conn_id='pcd_api_conn',
        endpoint='{{ var.value.pcd_status_tracker_url }}',
        method='GET',
    )

    financial_expense = SimpleHttpOperator(
        task_id='Financial_Expense',
        http_conn_id='pcd_api_conn',
        endpoint='{{ var.value.pcd_financial_expense_url }}',
        method='GET',
    )

    upcc_financial_reporting = SimpleHttpOperator(
        task_id='UPCC_Financial_Reportingr',
        http_conn_id='pcd_api_conn',
        endpoint='{{ var.value.pcd_upcc_financial_reporting_url }}',
        method='GET',
    )

    chc_financial_reporting = SimpleHttpOperator(
        task_id='CHC_Financial_reporting',
        http_conn_id='pcd_api_conn',
        endpoint='{{ var.value.pcd_chc_financial_reporting_url }}',
        method='GET',
    )

    pcn_financial_reporting = SimpleHttpOperator(
        task_id='PCN_Financial_Reporting',
        http_conn_id='pcd_api_conn',
        endpoint='{{ var.value.pcd_pcn_financial_reporting_url }}',
        method='GET',
    )

    nppcc_financial_reporting = SimpleHttpOperator(
        task_id='NPPCC_Financial_Reporting',
        http_conn_id='pcd_api_conn',
        endpoint='{{ var.value.pcd_nppcc_financial_reporting_url }}',
        method='GET',
    )

    fiscal_year_reporting_dates = SimpleHttpOperator(
        task_id='Fiscal_Year_Reporting_Dates',
        http_conn_id='pcd_api_conn',
        endpoint='{{ var.value.pcd_fiscal_year_reporting_dates_url }}',
        method='GET',
    )

    upcc_pcps = SimpleHttpOperator(
        task_id='UPCC_Primary_Care_Patient_Services',
        http_conn_id='pcd_api_conn',
        endpoint='{{ var.value.pcd_upcc_pcps_url }}',
        method='GET',
    )

    chc_pcps = SimpleHttpOperator(
        task_id='CHC_Primary_Care_Patient_Services',
        http_conn_id='pcd_api_conn',
        endpoint='{{ var.value.pcd_chc_pcps_url }}',
        method='GET',
    )

    practitioner_role_mapping = SimpleHttpOperator(
        task_id='Practitioner_Role_Mapping',
        http_conn_id='pcd_api_conn',
        endpoint='{{ var.value.pcd_practitioner_role_mapping_url }}',
        method='GET',
    )

    # 4. Start_PCD_Extract_2 (Mechanism: unknown)
    start_pcd_extract_2 = PythonOperator(
        task_id='Start_PCD_Extract_2',
        python_callable=dummy_task_func,
        op_args=['Start_PCD_Extract_2'],
    )

    # --- Phase 2 HTTP Requests ---
    provincial_risk_tracking = SimpleHttpOperator(
        task_id='Provincial_Risk_Tracking',
        http_conn_id='pcd_api_conn',
        endpoint='{{ var.value.pcd_provincial_risk_tracking_url }}',
        method='GET',
    )

    decision_log = SimpleHttpOperator(
        task_id='Decision_Log',
        http_conn_id='pcd_api_conn',
        endpoint='{{ var.value.pcd_decision_log_url }}',
        method='GET',
    )

    ha_hierarchy = SimpleHttpOperator(
        task_id='HA_Hierarchy',
        http_conn_id='pcd_api_conn',
        endpoint='{{ var.value.pcd_ha_hierarchy_url }}',
        method='GET',
    )

    hr_records = SimpleHttpOperator(
        task_id='HR_Records',
        http_conn_id='pcd_api_conn',
        endpoint='{{ var.value.pcd_hr_records_url }}',
        method='GET',
    )

    upcc_budget = SimpleHttpOperator(
        task_id='UPPC_Budget',
        http_conn_id='pcd_api_conn',
        endpoint='{{ var.value.pcd_upcc_budget_url }}',
        method='GET',
    )

    chc_budget = SimpleHttpOperator(
        task_id='CHC_Budget',
        http_conn_id='pcd_api_conn',
        endpoint='{{ var.value.pcd_chc_budget_url }}',
        method='GET',
    )

    pcn_budget = SimpleHttpOperator(
        task_id='PCN_Budget',
        http_conn_id='pcd_api_conn',
        endpoint='{{ var.value.pcd_pcn_budget_url }}',
        method='GET',
    )

    nppcc_budget = SimpleHttpOperator(
        task_id='NPPCC_Budget',
        http_conn_id='pcd_api_conn',
        endpoint='{{ var.value.pcd_nppcc_budget_url }}',
        method='GET',
    )

    # 23. PCD_file_upload (Mechanism: kubernetes_job)
    pcd_file_upload = KubernetesPodOperator(
        task_id='PCD_file_upload',
        name='pcd-file-upload',
        image='busybox',
        cmds=["/bin/sh", "-c"],
        arguments=["echo uploading files"],
    )

    # 24. ETL_Notification (Mechanism: notification)
    etl_notification = EmailOperator(
        task_id='ETL_Notification',
        to='admin@example.com',
        subject='PCD ETL Pipeline Status',
        html_content='The PCD ETL pipeline has completed its execution.',
    )

    # --- Dependency Mapping ---

    # Initial Checks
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
        upcc_pcps,
        chc_pcps,
        practitioner_role_mapping
    ]

    # Fan-in to Start_PCD_Extract_2
    [
        status_tracker,
        financial_expense,
        upcc_financial_reporting,
        chc_financial_reporting,
        pcn_financial_reporting,
        nppcc_financial_reporting,
        fiscal_year_reporting_dates,
        upcc_pcps,
        chc_pcps,
        practitioner_role_mapping
    ] >> start_pcd_extract_2

    # Fan-out from Start_PCD_Extract_2
    start_pcd_extract_2 >> [
        provincial_risk_tracking,
        decision_log,
        ha_hierarchy,
        hr_records,
        upcc_budget,
        chc_budget,
        pcn_budget,
        nppcc_budget
    ]

    # Fan-in to PCD_file_upload
    [
        provincial_risk_tracking,
        decision_log,
        ha_hierarchy,
        hr_records,
        upcc_budget,
        chc_budget,
        pcn_budget,
        nppcc_budget
    ] >> pcd_file_upload

    # Final Step
    pcd_file_upload >> etl_notification