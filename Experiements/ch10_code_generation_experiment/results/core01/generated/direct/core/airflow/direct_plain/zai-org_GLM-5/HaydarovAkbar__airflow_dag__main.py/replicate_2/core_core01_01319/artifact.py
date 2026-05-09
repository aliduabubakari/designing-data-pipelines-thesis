from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.trigger_dagrun import TriggerDagRunOperator
from airflow.sensors.sql import SqlSensor
from airflow.sensors.external_task import ExternalTaskSensor
import logging

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'email': ['test@gmail.com'],
    'email_on_failure': True,
    'email_on_retry': False,
    'retries': 0,
}


def get_load_id(**context):
    """Generate load identifier for the session."""
    load_id = f"load_{datetime.now().strftime('%Y%m%d_%H%M%S')}"
    context['ti'].xcom_push(key='load_id', value=load_id)
    logging.info(f"Generated load_id: {load_id}")
    return load_id


def workflow_registration(**context):
    """Register workflow session in metadata system."""
    load_id = context['ti'].xcom_pull(key='load_id', task_ids='get_load_id')
    logging.info(f"Registering workflow for load_id: {load_id}")
    return load_id


def send_flg_to_sap(**context):
    """Send completion flag to SAP system after client segmentation loading."""
    logging.info("Sending completion flag to SAP system")
    # Query wk_export.ds_client_segmentation_last_v and send flag to SAP
    # SAP integration via sap_conn HTTP API
    return "flag_sent"


def end(**context):
    """Finalize workflow session with success status."""
    load_id = context['ti'].xcom_pull(key='load_id', task_ids='get_load_id')
    logging.info(f"Finalizing workflow for load_id: {load_id}")
    return "success"


def failure_notification(context):
    """Send notification email on workflow failure."""
    dag_id = context.get('dag').dag_id
    task_instance = context.get('task_instance')
    exception = context.get('exception')
    logging.error(f"DAG {dag_id} execution failed. Exception: {exception}")


with DAG(
    dag_id='WF_MAIN_DATASETS_LOAD_L2_TO_L2',
    default_args=default_args,
    description='Main workflow for loading datasets from DWH L2 to L2 with segmentation processing and SAP integration',
    schedule_interval=None,
    start_date=datetime(2024, 12, 22),
    catchup=False,
    on_failure_callback=failure_notification,
) as dag:

    # Wait for L1 to L2 load completion flag
    wait_for_l2_full_load = SqlSensor(
        task_id='wait_for_l2_full_load',
        conn_id='dwh',
        sql="select * from md.dwh_flag where flag_cd = 'l1_to_l2_load_successfull' and bussines_date = current_date - 1",
        poke_interval=60,
        mode='poke',
    )

    # Generate load identifier for the session
    get_load_id_task = PythonOperator(
        task_id='get_load_id',
        python_callable=get_load_id,
    )

    # Register workflow session in metadata system
    workflow_registration_task = PythonOperator(
        task_id='workflow_registration',
        python_callable=workflow_registration,
    )

    # Wait for previous successful execution completion
    wait_for_success_end = ExternalTaskSensor(
        task_id='wait_for_success_end',
        external_dag_id='WF_MAIN_DATASETS_LOAD_L2_TO_L2',
        external_task_id='end',
        poke_interval=100,
        execution_delta=timedelta(days=1),
        mode='poke',
    )

    # Trigger session cleanup workflow
    run_sys_kill_all_session_pg = TriggerDagRunOperator(
        task_id='run_sys_kill_all_session_pg',
        trigger_dag_id='sys_kill_all_session_pg',
        wait_for_completion=True,
    )

    # Trigger data preparation for reports workflow
    run_wf_data_preparation_for_reports = TriggerDagRunOperator(
        task_id='run_wf_data_preparation_for_reports',
        trigger_dag_id='wf_data_preparation_for_reports',
        wait_for_completion=True,
        pool='dwh_l2',
    )

    # Trigger client segmentation data load workflow
    load_ds_client_segmentation = TriggerDagRunOperator(
        task_id='load_ds_client_segmentation',
        trigger_dag_id='l1_to_l2_p_load_data_ds_client_segmentation_full',
        wait_for_completion=True,
    )

    # Send completion flag to SAP system
    send_flg_to_sap_task = PythonOperator(
        task_id='send_flg_to_sap',
        python_callable=send_flg_to_sap,
    )

    # Finalize workflow session
    end_task = PythonOperator(
        task_id='end',
        python_callable=end,
    )

    # Define task dependencies
    wait_for_l2_full_load >> get_load_id_task >> workflow_registration_task >> wait_for_success_end >> run_sys_kill_all_session_pg
    run_sys_kill_all_session_pg >> [run_wf_data_preparation_for_reports, load_ds_client_segmentation]
    load_ds_client_segmentation >> send_flg_to_sap_task >> end_task
    run_wf_data_preparation_for_reports >> end_task