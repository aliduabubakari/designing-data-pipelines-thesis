from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.sensors.sql import SqlSensor
from airflow.sensors.external_task import ExternalTaskSensor
from airflow.operators.trigger_dagrun import TriggerDagRunOperator
from airflow.operators.email import EmailOperator
from airflow.utils.trigger_rule import TriggerRule

# -----------------------------------------------------------------------------
# Python Callables
# -----------------------------------------------------------------------------

def get_load_id_func(**kwargs):
    """Generate load identifier for the session."""
    load_id = f"LOAD_{datetime.now().strftime('%Y%m%d_%H%M%S')}"
    kwargs['ti'].xcom_push(key='load_id', value=load_id)
    return load_id

def workflow_registration_func(**kwargs):
    """Register workflow session in metadata system."""
    load_id = kwargs['ti'].xcom_pull(task_ids='get_load_id', key='load_id')
    # Logic to register session in metadata system using load_id
    pass

def end_func(**kwargs):
    """Finalize workflow session with success status."""
    load_id = kwargs['ti'].xcom_pull(task_ids='get_load_id', key='load_id')
    # Logic to finalize session with success status
    pass

def send_flg_to_sap_func(**kwargs):
    """Send completion flag to SAP system after client segmentation loading completes."""
    # Reads from table: wk_export.ds_client_segmentation_last_v
    # Sends flag to SAP via sap_conn
    pass

def send_failure_notification(**context):
    """DAG-level failure callback for email notification."""
    # In production, use smtplib or Airflow's built-in email backend
    # context contains execution details on failure
    pass

# -----------------------------------------------------------------------------
# DAG Definition
# -----------------------------------------------------------------------------

default_args = {
    'owner': 'airflow',
    'start_date': datetime(2024, 12, 22),
    'retries': 0,
    'retry_delay': timedelta(minutes=5),
}

with DAG(
    dag_id='wf_main_datasets_load_l2_to_l2',
    default_args=default_args,
    description='Main workflow for loading datasets from DWH L2 to L2 with segmentation processing and SAP integration',
    schedule_interval=None,
    catchup=False,
    on_failure_callback=send_failure_notification,
    tags=['data_warehouse', 'l2_load', 'sap_integration'],
) as dag:

    # 1. Wait for L1 to L2 data load completion flag
    wait_for_l2_full_load = SqlSensor(
        task_id='wait_for_l2_full_load',
        sql="select * from md.dwh_flag where flag_cd = 'l1_to_l2_load_successfull' and bussines_date = current_date - 1",
        poke_interval=60,
        timeout=600,
        conn_id='dwh',
    )

    # 2. Generate load identifier
    get_load_id = PythonOperator(
        task_id='get_load_id',
        python_callable=get_load_id_func,
        retries=0,
    )

    # 3. Register workflow session
    workflow_registration = PythonOperator(
        task_id='workflow_registration',
        python_callable=workflow_registration_func,
        retries=0,
    )

    # 4. Wait for previous successful execution completion
    wait_for_success_end = ExternalTaskSensor(
        task_id='wait_for_success_end',
        external_dag_id='WF_MAIN_DATASETS_LOAD_L2_TO_L2',
        external_task_id='end',
        poke_interval=100,
        execution_delta=timedelta(days=1),
        timeout=600,
    )

    # 5. Trigger session cleanup workflow
    run_sys_kill_all_session_pg = TriggerDagRunOperator(
        task_id='run_sys_kill_all_session_pg',
        trigger_dag_id='sys_kill_all_session_pg',
        wait_for_completion=True,
        retries=0,
    )

    # 6. Trigger data preparation for reports workflow
    run_wf_data_preparation_for_reports = TriggerDagRunOperator(
        task_id='run_wf_data_preparation_for_reports',
        trigger_dag_id='wf_data_preparation_for_reports',
        wait_for_completion=True,
        pool='dwh_l2',
        pool_slots=1,
        retries=0,
    )

    # 7. Trigger client segmentation data load workflow
    load_ds_client_segmentation = TriggerDagRunOperator(
        task_id='load_ds_client_segmentation',
        trigger_dag_id='l1_to_l2_p_load_data_ds_client_segmentation_full',
        wait_for_completion=True,
        retries=0,
    )

    # 8. Send completion flag to SAP
    send_flg_to_sap = PythonOperator(
        task_id='send_flg_to_sap',
        python_callable=send_flg_to_sap_func,
        retries=0,
    )

    # 9. Finalize workflow session
    end = PythonOperator(
        task_id='end',
        python_callable=end_func,
        retries=0,
    )

    # 10. Send notification email on workflow failure
    email_on_failure = EmailOperator(
        task_id='email_on_failure',
        to='test@gmail.com',
        subject='Airflow DAG Execution Failure',
        html_content='<p>Workflow failed. Please check logs.</p>',
        trigger_rule=TriggerRule.NONE_FAILED,
    )

    # -----------------------------------------------------------------------------
    # Dependencies
    # -----------------------------------------------------------------------------
    wait_for_l2_full_load >> get_load_id >> workflow_registration >> wait_for_success_end >> run_sys_kill_all_session_pg
    run_sys_kill_all_session_pg >> run_wf_data_preparation_for_reports
    run_sys_kill_all_session_pg >> load_ds_client_segmentation >> send_flg_to_sap
    run_wf_data_preparation_for_reports >> end
    send_flg_to_sap >> end
    end >> email_on_failure