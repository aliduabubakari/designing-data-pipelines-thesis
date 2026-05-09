from datetime import datetime, timedelta
import logging

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.sensors.sql import SqlSensor
from airflow.sensors.external_task import ExternalTaskSensor
from airflow.operators.trigger_dagrun import TriggerDagRunOperator
from airflow.operators.email import EmailOperator

logger = logging.getLogger(__name__)


def generate_load_id(**context):
    load_id = f"LOAD_{datetime.now().strftime('%Y%m%d_%H%M%S')}"
    context['ti'].xcom_push(key='load_id', value=load_id)
    logger.info("Generated load_id: %s", load_id)


def register_workflow(**context):
    load_id = context['ti'].xcom_pull(task_ids='get_load_id', key='load_id')
    logger.info("Registering workflow session with load_id: %s", load_id)


def finalize_workflow(**context):
    load_id = context['ti'].xcom_pull(task_ids='get_load_id', key='load_id')
    logger.info("Finalizing workflow session with load_id: %s", load_id)


def send_flag_to_sap(**context):
    logger.info("Reading from wk_export.ds_client_segmentation_last_v and sending completion flag to SAP...")
    # Implementation would use SQLAlchemy or requests with sap_conn here


default_args = {
    'owner': 'airflow',
    'start_date': datetime(2024, 12, 22),
    'retries': 0,
    'retry_delay': timedelta(minutes=5),
}

with DAG(
    dag_id='WF_MAIN_DATASETS_LOAD_L2_TO_L2',
    default_args=default_args,
    schedule_interval=None,
    catchup=False,
    description='Main workflow for loading datasets from DWH L2 to L2 with segmentation processing and SAP integration',
) as dag:

    wait_for_l2_full_load = SqlSensor(
        task_id='wait_for_l2_full_load',
        sql="select * from md.dwh_flag where flag_cd = 'l1_to_l2_load_successfull' and bussines_date = current_date - 1",
        poke_interval=60,
        timeout=600,
        conn_id='dwh',
    )

    get_load_id = PythonOperator(
        task_id='get_load_id',
        python_callable=generate_load_id,
    )

    workflow_registration = PythonOperator(
        task_id='workflow_registration',
        python_callable=register_workflow,
    )

    wait_for_success_end = ExternalTaskSensor(
        task_id='wait_for_success_end',
        external_dag_id='WF_MAIN_DATASETS_LOAD_L2_TO_L2',
        external_task_id='end',
        poke_interval=100,
        execution_delta=timedelta(days=1),
    )

    run_sys_kill_all_session_pg = TriggerDagRunOperator(
        task_id='run_sys_kill_all_session_pg',
        trigger_dag_id='sys_kill_all_session_pg',
        wait_for_completion=True,
        retries=0,
    )

    run_wf_data_preparation_for_reports = TriggerDagRunOperator(
        task_id='run_wf_data_preparation_for_reports',
        trigger_dag_id='wf_data_preparation_for_reports',
        wait_for_completion=True,
        pool='dwh_l2',
        pool_slots=1,
        retries=0,
    )

    load_ds_client_segmentation = TriggerDagRunOperator(
        task_id='load_ds_client_segmentation',
        trigger_dag_id='l1_to_l2_p_load_data_ds_client_segmentation_full',
        wait_for_completion=True,
        retries=0,
    )

    send_flg_to_sap = PythonOperator(
        task_id='send_flg_to_sap',
        python_callable=send_flag_to_sap,
    )

    end = PythonOperator(
        task_id='end',
        python_callable=finalize_workflow,
    )

    email_on_failure = EmailOperator(
        task_id='email_on_failure',
        to='test@gmail.com',
        subject='Airflow DAG Execution Failure',
        html_content='<p>Workflow execution failed.</p>',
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
    end >> email_on_failure