from airflow import DAG
from datetime import datetime, timedelta
from airflow.operators.python import PythonOperator
from airflow.operators.email import EmailOperator
from airflow.providers.cncf.kubernetes.operators.pod import KubernetesPodOperator
import requests
import logging

logger = logging.getLogger(__name__)


def fetch_pcd_data(**context):
    task_id = context['task_instance'].task_id
    endpoint = context['params'].get('endpoint', '')
    logger.info(f"Starting HTTP request for {task_id} to {endpoint}")
    try:
        response = requests.get(endpoint, timeout=60)
        response.raise_for_status()
        logger.info(f"Successfully fetched data for {task_id}")
    except Exception as e:
        logger.error(f"HTTP request failed for {task_id}: {e}")
        raise


def run_extract_phase(**context):
    logger.info(f"Executing extract phase: {context['task_instance'].task_id}")


default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'email_on_failure': True,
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
    tags=['healthcare', 'etl', 'pcd'],
) as dag:

    check_sftp = KubernetesPodOperator(
        task_id='Check_PCD_SFTP_Folder',
        name='check-pcd-sftp',
        image='busybox',
        namespace='default',
        in_cluster=True,
        config_file=None,
        image_pull_policy='IfNotPresent',
        env=[{'name': 'JOB_TEMPLATE_FILE', 'value': '{{ var.value.pcd_emtysftp_job }}'}],
        get_logs=True,
        do_xcom_push=False,
    )

    check_shared = KubernetesPodOperator(
        task_id='Check_PCD_Shared_Folder',
        name='check-pcd-shared',
        image='busybox',
        namespace='default',
        in_cluster=True,
        config_file=None,
        image_pull_policy='IfNotPresent',
        env=[{'name': 'JOB_TEMPLATE_FILE', 'value': '{{ var.value.pcd_emtydir_job }}'}],
        get_logs=True,
        do_xcom_push=False,
    )

    start_extract_1 = PythonOperator(
        task_id='Start_PCD_Extract_1',
        python_callable=run_extract_phase,
    )

    status_tracker = PythonOperator(
        task_id='Status_Tracker',
        python_callable=fetch_pcd_data,
        params={'endpoint': '{{ var.value.pcd_status_tracker_url }}'},
    )
    financial_expense = PythonOperator(
        task_id='Financial_Expense',
        python_callable=fetch_pcd_data,
        params={'endpoint': '{{ var.value.pcd_financial_expense_url }}'},
    )
    upcc_financial = PythonOperator(
        task_id='UPCC_Financial_Reportingr',
        python_callable=fetch_pcd_data,
        params={'endpoint': '{{ var.value.pcd_upcc_financial_reporting_url }}'},
    )
    chc_financial = PythonOperator(
        task_id='CHC_Financial_reporting',
        python_callable=fetch_pcd_data,
        params={'endpoint': '{{ var.value.pcd_chc_financial_reporting_url }}'},
    )
    pcn_financial = PythonOperator(
        task_id='PCN_Financial_Reporting',
        python_callable=fetch_pcd_data,
        params={'endpoint': '{{ var.value.pcd_pcn_financial_reporting_url }}'},
    )
    nppcc_financial = PythonOperator(
        task_id='NPPCC_Financial_Reporting',
        python_callable=fetch_pcd_data,
        params={'endpoint': '{{ var.value.pcd_nppcc_financial_reporting_url }}'},
    )
    fiscal_dates = PythonOperator(
        task_id='Fiscal_Year_Reporting_Dates',
        python_callable=fetch_pcd_data,
        params={'endpoint': '{{ var.value.pcd_fiscal_year_reporting_dates_url }}'},
    )
    upcc_pcps = PythonOperator(
        task_id='UPCC_Primary_Care_Patient_Services',
        python_callable=fetch_pcd_data,
        params={'endpoint': '{{ var.value.pcd_upcc_pcps_url }}'},
    )
    chc_pcps = PythonOperator(
        task_id='CHC_Primary_Care_Patient_Services',
        python_callable=fetch_pcd_data,
        params={'endpoint': '{{ var.value.pcd_chc_pcps_url }}'},
    )
    practitioner = PythonOperator(
        task_id='Practitioner_Role_Mapping',
        python_callable=fetch_pcd_data,
        params={'endpoint': '{{ var.value.pcd_practitioner_role_mapping_url }}'},
    )

    start_extract_1 >> [status_tracker, financial_expense, upcc_financial, chc_financial, pcn_financial, nppcc_financial, fiscal_dates, upcc_pcps, chc_pcps, practitioner]

    start_extract_2 = PythonOperator(
        task_id='Start_PCD_Extract_2',
        python_callable=run_extract_phase,
    )

    status_tracker >> start_extract_2
    financial_expense >> start_extract_2
    upcc_financial >> start_extract_2
    chc_financial >> start_extract_2
    pcn_financial >> start_extract_2
    nppcc_financial >> start_extract_2
    fiscal_dates >> start_extract_2
    upcc_pcps >> start_extract_2
    chc_pcps >> start_extract_2
    practitioner >> start_extract_2

    provincial_risk = PythonOperator(
        task_id='Provincial_Risk_Tracking',
        python_callable=fetch_pcd_data,
        params={'endpoint': '{{ var.value.pcd_provincial_risk_tracking_url }}'},
    )
    decision_log = PythonOperator(
        task_id='Decision_Log',
        python_callable=fetch_pcd_data,
        params={'endpoint': '{{ var.value.pcd_decision_log_url }}'},
    )
    ha_hierarchy = PythonOperator(
        task_id='HA_Hierarchy',
        python_callable=fetch_pcd_data,
        params={'endpoint': '{{ var.value.pcd_ha_hierarchy_url }}'},
    )
    hr_records = PythonOperator(
        task_id='HR_Records',
        python_callable=fetch_pcd_data,
        params={'endpoint': '{{ var.value.pcd_hr_records_url }}'},
    )
    uppc_budget = PythonOperator(
        task_id='UPPC_Budget',
        python_callable=fetch_pcd_data,
        params={'endpoint': '{{ var.value.pcd_upcc_budget_url }}'},
    )
    chc_budget = PythonOperator(
        task_id='CHC_Budget',
        python_callable=fetch_pcd_data,
        params={'endpoint': '{{ var.value.pcd_chc_budget_url }}'},
    )
    pcn_budget = PythonOperator(
        task_id='PCN_Budget',
        python_callable=fetch_pcd_data,
        params={'endpoint': '{{ var.value.pcd_pcn_budget_url }}'},
    )
    nppcc_budget = PythonOperator(
        task_id='NPPCC_Budget',
        python_callable=fetch_pcd_data,
        params={'endpoint': '{{ var.value.pcd_nppcc_budget_url }}'},
    )

    start_extract_2 >> [provincial_risk, decision_log, ha_hierarchy, hr_records, uppc_budget, chc_budget, pcn_budget, nppcc_budget]

    pcd_file_upload = KubernetesPodOperator(
        task_id='PCD_file_upload',
        name='pcd-file-upload',
        image='busybox',
        namespace='default',
        in_cluster=True,
        config_file=None,
        image_pull_policy='IfNotPresent',
        env=[{'name': 'JOB_TEMPLATE_FILE', 'value': '{{ var.value.pcd_job }}'}],
        get_logs=True,
        do_xcom_push=False,
    )

    provincial_risk >> pcd_file_upload
    decision_log >> pcd_file_upload
    ha_hierarchy >> pcd_file_upload
    hr_records >> pcd_file_upload
    uppc_budget >> pcd_file_upload
    chc_budget >> pcd_file_upload
    pcn_budget >> pcd_file_upload
    nppcc_budget >> pcd_file_upload

    etl_notification = EmailOperator(
        task_id='ETL_Notification',
        to='data-team@example.com',
        subject='PCD ETL Pipeline Execution Result',
        html_content='<p>PCD ETL pipeline has completed successfully.</p>',
    )

    pcd_file_upload >> etl_notification