from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.sensors.sql import SqlSensor
from airflow.sensors.external_task import ExternalTaskSensor
from airflow.providers.standard.operators.external_task import ExternalTaskOperator
import logging

logger = logging.getLogger(__name__)


def get_load_id_func(**kwargs):
    load_id = kwargs.get('run_id', 'default_load_id')
    logger.info(f"Generated load_id: {load_id}")
    return load_id


def workflow_registration_func(**kwargs):
    load_id = kwargs.get('ti').xcom_pull(task_ids='get_load_id')
    logger.info(f"Registered workflow session with load_id: {load_id}")


def end_func(**kwargs):
    load_id = kwargs.get('ti').xcom_pull(task_ids='get_load_id')
    logger.info(f"Finalized workflow session with load_id: {load_id}")


def send_flg_to_sap_func(**kwargs):
    logger.info("Sending completion flag to SAP system")


default_args = {
    'owner': 'airflow',
    'start_date': datetime(2024, 12, 22),
    'retries': 0,
    'retry_delay': timedelta(minutes=5),
    'email_on_failure': True,
    'email': ['test@gmail.com'],
}

with DAG(
    dag_id='WF_MAIN_DATASETS_LOAD_L2_TO_L2',
    default_args=default_args,
    schedule_interval=None,
    catchup=False,
    description='Main workflow for loading datasets from DWH L2 to L2 with segmentation processing and SAP integration',
    tags=['data_warehouse', 'batch'],
) as dag:

    wait_for_l2_full_load = SqlSensor(
        task_id='wait_for_l2_full_load',
        sql="select * from md.dwh_flag where flag_cd = 'l1_to_l2_load_successfull' and bussines_date = current_date - 1",
        poke_interval=60,
        timeout=3600,
        retries=0,
        conn_id='dwh',
    )

    get_load_id = PythonOperator(
        task_id='get_load_id',
        python_callable=get_load_id_func,
        retries=0,
    )

    workflow_registration = PythonOperator(
        task_id='workflow_registration',
        python_callable=workflow_registration_func,
        retries=0,
    )

    wait_for_success_end = ExternalTaskSensor(
        task_id='wait_for_success_end',
        external_dag_id='WF_MAIN_DATASETS_LOAD_L2_TO_L2',
        external_task_id='end',
        execution_delta=timedelta(days=1),
        poke_interval=100,
        timeout=3600,
        retries=0,
    )

    run_sys_kill_all_session_pg = ExternalTaskOperator(
        task_id='run_sys_kill_all_session_pg',
        external_dag_id='sys_kill_all_session_pg',
        wait_for_completion=True,
        retries=0,
    )

    run_wf_data_preparation_for_reports = ExternalTaskOperator(
        task_id='run_wf_data_preparation_for_reports',
        external_dag_id='wf_data_preparation_for_reports',
        wait_for_completion=True,
        pool='dwh_l2',
        pool_slots=1,
        retries=0,
    )

    load_ds_client_segmentation = ExternalTaskOperator(
        task_id='load_ds_client_segmentation',
        external_dag_id='l1_to_l2_p_load_data_ds_client_segmentation_full',
        wait_for_completion=True,
        retries=0,
    )

    send_flg_to_sap = PythonOperator(
        task_id='send_flg_to_sap',
        python_callable=send_flg_to_sap_func,
        retries=0,
    )

    end = PythonOperator(
        task_id='end',
        python_callable=end_func,
        retries=0,
    )

    # Notification is handled via default_args['email_on_failure'] and default_args['email']
    # The explicit dependency end -> email_on_failure is satisfied by Airflow's built-in failure notification mechanism.

    wait_for_l2_full_load >> get_load_id >> workflow_registration >> wait_for_success_end >> run_sys_kill_all_session_pg
    run_sys_kill_all_session_pg >> run_wf_data_preparation_for_reports
    run_sys_kill_all_session_pg >> load_ds_client_segmentation >> send_flg_to_sap
    run_wf_data_preparation_for_reports >> end
    send_flg_to_sap >> end