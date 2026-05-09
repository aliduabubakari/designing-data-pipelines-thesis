from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.sensors.sql import SqlSensor
from airflow.operators.trigger_dagrun import TriggerDagRunOperator
from airflow.utils.email import send_email
from airflow.exceptions import AirflowException
from datetime import datetime, timedelta
import logging

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'start_date': datetime(2024, 12, 22),
    'retries': 0,
    'retry_delay': timedelta(minutes=5),
}

def get_load_id_func():
    load_id = f"load_{datetime.now().strftime('%Y%m%d_%H%M%S')}"
    return load_id

def workflow_registration_func(**context):
    load_id = context['ti'].xcom_pull(task_ids='get_load_id')
    logging.info(f"Registering workflow session with load_id: {load_id}")
    # Placeholder for actual registration logic
    return load_id

def end_func(**context):
    load_id = context['ti'].xcom_pull(task_ids='get_load_id')
    logging.info(f"Finalizing workflow session {load_id} with success status")
    # Placeholder for finalization logic

def send_flg_to_sap_func(**context):
    logging.info("Sending completion flag to SAP system")
    # Placeholder for SAP integration logic
    # Would use table: wk_export.ds_client_segmentation_last_v

def email_on_failure_func(context):
    subject = "Airflow DAG Execution Failure"
    recipients = "test@gmail.com"
    send_email(to=recipients, subject=subject, html_content="Workflow execution failed.")

with DAG(
    'WF_MAIN_DATASETS_LOAD_L2_TO_L2',
    default_args=default_args,
    schedule_interval=None,
    catchup=False,
    on_failure_callback=email_on_failure_func,
) as dag:

    wait_for_l2_full_load = SqlSensor(
        task_id='wait_for_l2_full_load',
        conn_id='dwh',
        sql="SELECT * FROM md.dwh_flag WHERE flag_cd = 'l1_to_l2_load_successfull' AND bussines_date = CURRENT_DATE - 1",
        poke_interval=60,
        mode='poke'
    )

    get_load_id = PythonOperator(
        task_id='get_load_id',
        python_callable=get_load_id_func
    )

    workflow_registration = PythonOperator(
        task_id='workflow_registration',
        python_callable=workflow_registration_func,
        provide_context=True
    )

    wait_for_success_end = SqlSensor(
        task_id='wait_for_success_end',
        conn_id='dwh',
        sql="SELECT 1 FROM airflow.task_instance WHERE dag_id = 'WF_MAIN_DATASETS_LOAD_L2_TO_L2' AND task_id = 'end' AND execution_date::date = CURRENT_DATE - 1 AND state = 'success'",
        poke_interval=100,
        mode='poke'
    )

    run_sys_kill_all_session_pg = TriggerDagRunOperator(
        task_id='run_sys_kill_all_session_pg',
        trigger_dag_id='sys_kill_all_session_pg',
        wait_for_completion=True
    )

    run_wf_data_preparation_for_reports = TriggerDagRunOperator(
        task_id='run_wf_data_preparation_for_reports',
        trigger_dag_id='wf_data_preparation_for_reports',
        wait_for_completion=True,
        pool='dwh_l2',
        pool_slots=1
    )

    load_ds_client_segmentation = TriggerDagRunOperator(
        task_id='load_ds_client_segmentation',
        trigger_dag_id='l1_to_l2_p_load_data_ds_client_segmentation_full',
        wait_for_completion=True
    )

    send_flg_to_sap = PythonOperator(
        task_id='send_flg_to_sap',
        python_callable=send_flg_to_sap_func,
        provide_context=True
    )

    end = PythonOperator(
        task_id='end',
        python_callable=end_func,
        provide_context=True
    )

    wait_for_l2_full_load >> get_load_id
    get_load_id >> workflow_registration
    workflow_registration >> wait_for_success_end
    wait_for_success_end >> run_sys_kill_all_session_pg
    run_sys_kill_all_session_pg >> run_wf_data_preparation_for_reports
    run_sys_kill_all_session_pg >> load_ds_client_segmentation
    load_ds_client_segmentation >> send_flg_to_sap
    run_wf_data_preparation_for_reports >> end
    send_flg_to_sap >> end