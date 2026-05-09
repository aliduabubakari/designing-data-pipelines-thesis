from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.cncf.kubernetes.operators.pod import KubernetesPodOperator
from airflow.providers.smtp.operators.email import EmailOperator
import requests

# Default arguments for the DAG
default_args = {
    'owner': 'airflow',
    'start_date': datetime(2021, 1, 1),
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
    'email_on_failure': False,
    'email_on_retry': False,
}

with DAG(
    dag_id='bcgov__medis-scheduler__PCD-ETL',
    default_args=default_args,
    description='ETL pipeline for PCD data with multiple HTTP API calls and Kubernetes job, ending with email notification',
    schedule_interval=None,
    catchup=False,
    tags=['healthcare', 'etl', 'batch'],
) as dag:

    # Helper functions for task logic
    def run_kubernetes_job(job_template_var, **context):
        # In production, this would trigger a Kubernetes job using the specified template.
        # Placeholder implementation for orchestrator-appropriate container runner.
        print(f"Triggering Kubernetes job from variable: {job_template_var}")

    def fetch_pcd_data(endpoint, task_name, **context):
        # Mechanism: http_request
        print(f"Executing HTTP request for {task_name} to {endpoint}")
        try:
            response = requests.get(endpoint, timeout=30)
            response.raise_for_status()
            return response.json()
        except requests.RequestException as e:
            print(f"HTTP request failed for {task_name}: {e}")
            raise

    def run_extract_phase(phase, **context):
        # Mechanism: unknown (placeholder for extraction orchestration)
        print(f"Starting PCD Extract Phase {phase}")

    def send_etl_notification(**context):
        # Mechanism: notification
        print("Sending ETL notification based on pipeline execution results")

    # Step 1: Check_PCD_SFTP_Folder
    check_pcd_sftp_folder = KubernetesPodOperator(
        task_id='Check_PCD_SFTP_Folder',
        name='check-pcd-sftp-folder',
        namespace='default',
        image='busybox:latest',
        command=['sh', '-c', 'echo "Checking PCD SFTP folder for data availability"'],
        get_logs=True,
        do_xcom_push=False,
    )

    # Step 2: Check_PCD_Shared_Folder
    check_pcd_shared_folder = KubernetesPodOperator(
        task_id='Check_PCD_Shared_Folder',
        name='check-pcd-shared-folder',
        namespace='default',
        image='busybox:latest',
        command=['sh', '-c', 'echo "Checking PCD shared folder for data availability"'],
        get_logs=True,
        do_xcom_push=False,
    )

    # Step 3: Start_PCD_Extract_1
    start_pcd_extract_1 = PythonOperator(
        task_id='Start_PCD_Extract_1',
        python_callable=run_extract_phase,
        op_kwargs={'phase': 1},
    )

    # Step 4: Start_PCD_Extract_2
    start_pcd_extract_2 = PythonOperator(
        task_id='Start_PCD_Extract_2',
        python_callable=run_extract_phase,
        op_kwargs={'phase': 2},
    )

    # Step 5: Financial_Expense
    financial_expense = PythonOperator(
        task_id='Financial_Expense',
        python_callable=fetch_pcd_data,
        op_kwargs={'endpoint': '{{ var.value.pcd_financial_expense_url }}', 'task_name': 'Financial_Expense'},
    )

    # Step 6: UPCC_Financial_Reportingr
    upcc_financial_reporting = PythonOperator(
        task_id='UPCC_Financial_Reportingr',
        python_callable=fetch_pcd_data,
        op_kwargs={'endpoint': '{{ var.value.pcd_upcc_financial_reporting_url }}', 'task_name': 'UPCC_Financial_Reportingr'},
    )

    # Step 7: CHC_Financial_reporting
    chc_financial_reporting = PythonOperator(
        task_id='CHC_Financial_reporting',
        python_callable=fetch_pcd_data,
        op_kwargs={'endpoint': '{{ var.value.pcd_chc_financial_reporting_url }}', 'task_name': 'CHC_Financial_reporting'},
    )

    # Step 8: PCN_Financial_Reporting
    pcn_financial_reporting = PythonOperator(
        task_id='PCN_Financial_Reporting',
        python_callable=fetch_pcd_data,
        op_kwargs={'endpoint': '{{ var.value.pcd_pcn_financial_reporting_url }}', 'task_name': 'PCN_Financial_Reporting'},
    )

    # Step 9: NPPCC_Financial_Reporting
    nppcc_financial_reporting = PythonOperator(
        task_id='NPPCC_Financial_Reporting',
        python_callable=fetch_pcd_data,
        op_kwargs={'endpoint': '{{ var.value.pcd_nppcc_financial_reporting_url }}', 'task_name': 'NPPCC_Financial_Reporting'},
    )

    # Step 10: Fiscal_Year_Reporting_Dates
    fiscal_year_reporting_dates = PythonOperator(
        task_id='Fiscal_Year_Reporting_Dates',
        python_callable=fetch_pcd_data,
        op_kwargs={'endpoint': '{{ var.value.pcd_fiscal_year_reporting_dates_url }}', 'task_name': 'Fiscal_Year_Reporting_Dates'},
    )

    # Step 11: UPCC_Primary_Care_Patient_Services
    upcc_primary_care_patient_services = PythonOperator(
        task_id='UPCC_Primary_Care_Patient_Services',
        python_callable=fetch_pcd_data,
        op_kwargs={'endpoint': '{{ var.value.pcd_upcc_pcps_url }}', 'task_name': 'UPCC_Primary_Care_Patient_Services'},
    )

    # Step 12: CHC_Primary_Care_Patient_Services
    chc_primary_care_patient_services = PythonOperator(
        task_id='CHC_Primary_Care_Patient_Services',
        python_callable=fetch_pcd_data,
        op_kwargs={'endpoint': '{{ var.value.pcd_chc_pcps_url }}', 'task_name': 'CHC_Primary_Care_Patient_Services'},
    )

    # Step 13: Practitioner_Role_Mapping
    practitioner_role_mapping = PythonOperator(
        task_id='Practitioner_Role_Mapping',
        python_callable=fetch_pcd_data,
        op_kwargs={'endpoint': '{{ var.value.pcd_practitioner_role_mapping_url }}', 'task_name': 'Practitioner_Role_Mapping'},
    )

    # Step 14: Status_Tracker
    status_tracker = PythonOperator(
        task_id='Status_Tracker',
        python_callable=fetch_pcd_data,
        op_kwargs={'endpoint': '{{ var.value.pcd_status_tracker_url }}', 'task_name': 'Status_Tracker'},
    )

    # Step 15: HR_Records
    hr_records = PythonOperator(
        task_id='HR_Records',
        python_callable=fetch_pcd_data,
        op_kwargs={'endpoint': '{{ var.value.pcd_hr_records_url }}', 'task_name': 'HR_Records'},
    )

    # Step 16: Provincial_Risk_Tracking
    provincial_risk_tracking = PythonOperator(
        task_id='Provincial_Risk_Tracking',
        python_callable=fetch_pcd_data,
        op_kwargs={'endpoint': '{{ var.value.pcd_provincial_risk_tracking_url }}', 'task_name': 'Provincial_Risk_Tracking'},
    )

    # Step 17: Decision_Log
    decision_log = PythonOperator(
        task_id='Decision_Log',
        python_callable=fetch_pcd_data,
        op_kwargs={'endpoint': '{{ var.value.pcd_decision_log_url }}', 'task_name': 'Decision_Log'},
    )

    # Step 18: HA_Hierarchy
    ha_hierarchy = PythonOperator(
        task_id='HA_Hierarchy',
        python_callable=fetch_pcd_data,
        op_kwargs={'endpoint': '{{ var.value.pcd_ha_hierarchy_url }}', 'task_name': 'HA_Hierarchy'},
    )

    # Step 19: UPPC_Budget
    uppc_budget = PythonOperator(
        task_id='UPPC_Budget',
        python_callable=fetch_pcd_data,
        op_kwargs={'endpoint': '{{ var.value.pcd_upcc_budget_url }}', 'task_name': 'UPPC_Budget'},
    )

    # Step 20: CHC_Budget
    chc_budget = PythonOperator(
        task_id='CHC_Budget',
        python_callable=fetch_pcd_data,
        op_kwargs={'endpoint': '{{ var.value.pcd_chc_budget_url }}', 'task_name': 'CHC_Budget'},
    )

    # Step 21: PCN_Budget
    pcn_budget = PythonOperator(
        task_id='PCN_Budget',
        python_callable=fetch_pcd_data,
        op_kwargs={'endpoint': '{{ var.value.pcd_pcn_budget_url }}', 'task_name': 'PCN_Budget'},
    )

    # Step 22: NPPCC_Budget
    nppcc_budget = PythonOperator(
        task_id='NPPCC_Budget',
        python_callable=fetch_pcd_data,
        op_kwargs={'endpoint': '{{ var.value.pcd_nppcc_budget_url }}', 'task_name': 'NPPCC_Budget'},
    )

    # Step 23: PCD_file_upload
    pcd_file_upload = KubernetesPodOperator(
        task_id='PCD_file_upload',
        name='pcd-file-upload',
        namespace='default',
        image='busybox:latest',
        command=['sh', '-c', 'echo "Uploading and processing PCD files"'],
        get_logs=True,
        do_xcom_push=False,
    )

    # Step 24: ETL_Notification
    etl_notification = EmailOperator(
        task_id='ETL_Notification',
        to='data-team@example.com',
        subject='PCD ETL Pipeline Execution Result',
        html_content='<p>PCD ETL pipeline has completed execution. Please review logs for details.</p>',
        mime_charset='utf-8',
    )

    # Define explicit dependencies reflecting order, branching, parallelism, and gates
    check_pcd_sftp_folder >> check_pcd_shared_folder >> start_pcd_extract_1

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
        practitioner_role_mapping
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
        practitioner_role_mapping
    ] >> start_pcd_extract_2

    start_pcd_extract_2 >> [
        provincial_risk_tracking,
        decision_log,
        ha_hierarchy,
        hr_records,
        uppc_budget,
        chc_budget,
        pcn_budget,
        nppcc_budget
    ]

    [
        provincial_risk_tracking,
        decision_log,
        ha_hierarchy,
        hr_records,
        uppc_budget,
        chc_budget,
        pcn_budget,
        nppcc_budget
    ] >> pcd_file_upload

    pcd_file_upload >> etl_notification