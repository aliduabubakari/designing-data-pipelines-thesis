from datetime import datetime, timedelta
from airflow import DAG
from airflow.providers.cncf.kubernetes.operators.kubernetes_pod import KubernetesPodOperator
from airflow.providers.http.operators.http import SimpleHttpOperator
from airflow.operators.email import EmailOperator
from airflow.models import Variable

default_args = {
    'owner': 'bcgov',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
    'start_date': datetime(2021, 1, 1),
}

dag = DAG(
    'pcd-etl',
    default_args=default_args,
    description='ETL pipeline for PCD data with multiple HTTP API calls and Kubernetes job',
    schedule_interval=None,
    catchup=False,
    tags=['healthcare', 'ETL', 'PCD'],
)

# Step 1: Check PCD SFTP Folder
check_pcd_sftp_folder = KubernetesPodOperator(
    task_id='Check_PCD_SFTP_Folder',
    name='check-pcd-sftp-folder',
    namespace='default',
    pod_template_file=Variable.get('pcd_emtysftp_job'),
    is_delete_operator_pod=True,
    dag=dag,
)

# Step 2: Check PCD Shared Folder
check_pcd_shared_folder = KubernetesPodOperator(
    task_id='Check_PCD_Shared_Folder',
    name='check-pcd-shared-folder',
    namespace='default',
    pod_template_file=Variable.get('pcd_emtydir_job'),
    is_delete_operator_pod=True,
    dag=dag,
)

# Step 3: Start PCD Extract 1 (dummy task to trigger parallel HTTP calls)
start_pcd_extract_1 = KubernetesPodOperator(
    task_id='Start_PCD_Extract_1',
    name='start-pcd-extract-1',
    namespace='default',
    image='alpine:latest',
    cmds=['sh', '-c', 'echo "Starting PCD Extract 1"'],
    is_delete_operator_pod=True,
    dag=dag,
)

# HTTP Extraction Tasks - Phase 1
financial_expense = SimpleHttpOperator(
    task_id='Financial_Expense',
    method='GET',
    endpoint=Variable.get('pcd_financial_expense_url'),
    dag=dag,
)

upcc_financial_reporting = SimpleHttpOperator(
    task_id='UPCC_Financial_Reportingr',
    method='GET',
    endpoint=Variable.get('pcd_upcc_financial_reporting_url'),
    dag=dag,
)

chc_financial_reporting = SimpleHttpOperator(
    task_id='CHC_Financial_reporting',
    method='GET',
    endpoint=Variable.get('pcd_chc_financial_reporting_url'),
    dag=dag,
)

pcn_financial_reporting = SimpleHttpOperator(
    task_id='PCN_Financial_Reporting',
    method='GET',
    endpoint=Variable.get('pcd_pcn_financial_reporting_url'),
    dag=dag,
)

nppcc_financial_reporting = SimpleHttpOperator(
    task_id='NPPCC_Financial_Reporting',
    method='GET',
    endpoint=Variable.get('pcd_nppcc_financial_reporting_url'),
    dag=dag,
)

fiscal_year_reporting_dates = SimpleHttpOperator(
    task_id='Fiscal_Year_Reporting_Dates',
    method='GET',
    endpoint=Variable.get('pcd_fiscal_year_reporting_dates_url'),
    dag=dag,
)

upcc_primary_care_patient_services = SimpleHttpOperator(
    task_id='UPCC_Primary_Care_Patient_Services',
    method='GET',
    endpoint=Variable.get('pcd_upcc_pcps_url'),
    dag=dag,
)

chc_primary_care_patient_services = SimpleHttpOperator(
    task_id='CHC_Primary_Care_Patient_Services',
    method='GET',
    endpoint=Variable.get('pcd_chc_pcps_url'),
    dag=dag,
)

practitioner_role_mapping = SimpleHttpOperator(
    task_id='Practitioner_Role_Mapping',
    method='GET',
    endpoint=Variable.get('pcd_practitioner_role_mapping_url'),
    dag=dag,
)

status_tracker = SimpleHttpOperator(
    task_id='Status_Tracker',
    method='GET',
    endpoint=Variable.get('pcd_status_tracker_url'),
    dag=dag,
)

# Step 4: Start PCD Extract 2 (dummy task to trigger next parallel HTTP calls)
start_pcd_extract_2 = KubernetesPodOperator(
    task_id='Start_PCD_Extract_2',
    name='start-pcd-extract-2',
    namespace='default',
    image='alpine:latest',
    cmds=['sh', '-c', 'echo "Starting PCD Extract 2"'],
    is_delete_operator_pod=True,
    dag=dag,
)

# HTTP Extraction Tasks - Phase 2
provincial_risk_tracking = SimpleHttpOperator(
    task_id='Provincial_Risk_Tracking',
    method='GET',
    endpoint=Variable.get('pcd_provincial_risk_tracking_url'),
    dag=dag,
)

decision_log = SimpleHttpOperator(
    task_id='Decision_Log',
    method='GET',
    endpoint=Variable.get('pcd_decision_log_url'),
    dag=dag,
)

ha_hierarchy = SimpleHttpOperator(
    task_id='HA_Hierarchy',
    method='GET',
    endpoint=Variable.get('pcd_ha_hierarchy_url'),
    dag=dag,
)

hr_records = SimpleHttpOperator(
    task_id='HR_Records',
    method='GET',
    endpoint=Variable.get('pcd_hr_records_url'),
    dag=dag,
)

uppc_budget = SimpleHttpOperator(
    task_id='UPPC_Budget',
    method='GET',
    endpoint=Variable.get('pcd_upcc_budget_url'),
    dag=dag,
)

chc_budget = SimpleHttpOperator(
    task_id='CHC_Budget',
    method='GET',
    endpoint=Variable.get('pcd_chc_budget_url'),
    dag=dag,
)

pcn_budget = SimpleHttpOperator(
    task_id='PCN_Budget',
    method='GET',
    endpoint=Variable.get('pcd_pcn_budget_url'),
    dag=dag,
)

nppcc_budget = SimpleHttpOperator(
    task_id='NPPCC_Budget',
    method='GET',
    endpoint=Variable.get('pcd_nppcc_budget_url'),
    dag=dag,
)

# Step 23: PCD file upload
pcd_file_upload = KubernetesPodOperator(
    task_id='PCD_file_upload',
    name='pcd-file-upload',
    namespace='default',
    pod_template_file=Variable.get('pcd_job'),
    is_delete_operator_pod=True,
    dag=dag,
)

# Step 24: ETL Notification
etl_notification = EmailOperator(
    task_id='ETL_Notification',
    to=Variable.get('pcd_notification_email', default_var='admin@example.com'),
    subject='PCD ETL Pipeline Completed',
    html_content='<p>The PCD ETL pipeline has completed successfully.</p>',
    dag=dag,
)

# Define dependencies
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