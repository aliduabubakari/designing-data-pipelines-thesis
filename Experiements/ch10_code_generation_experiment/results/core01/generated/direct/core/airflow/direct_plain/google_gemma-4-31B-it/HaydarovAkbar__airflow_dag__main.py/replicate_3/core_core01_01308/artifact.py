from datetime import datetime, timedelta
import logging

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.postgres.sensors.sql import SqlSensor
from airflow.sensors.external_task import ExternalTaskSensor
from airflow.operators.trigger_dag import TriggerDagRunOperator
from airflow.operators.email import EmailOperator
from airflow.utils.trigger_rule import TriggerRule

# Default arguments for the DAG
default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 0,
    'execution_timeout': timedelta(hours=12),
}

def get_load_id_callable(**context):
    """Generate load identifier for the session"""
    import uuid
    load_id = str(uuid.uuid4())
    logging.info(f"Generated load_id: {load_id}")
    context['ti'].xcom_push(key='load_id', value=load_id)
    return load_id

def workflow_registration_callable(**context):
    """Register workflow session in metadata system"""
    load_id = context['ti'].xcom_pull(task_ids='get_load_id', key='load_id')
    logging.info(f"Registering workflow session for load_id: {load_id}")
    # Logic to register in metadata system would go here
    return True

def send_flg_to_sap_callable(**context):
    """Send completion flag to SAP system after client segmentation loading completes"""
    # Input table: wk_export.ds_client_segmentation_last_v
    logging.info("Sending completion flag to SAP system based on wk_export.ds_client_segmentation_last_v")
    # Logic for HTTP request to SAP (sap_conn) would go here
    return True

def end_workflow_callable(**context):
    """Finalize workflow session with success status"""
    load_id = context['ti'].xcom_pull(task_ids='get_load_id', key='load_id')
    logging.info(f"Finalizing workflow session for load_id: {load_id} with SUCCESS status")
    return True

with DAG(
    dag_id='WF_MAIN_DATASETS_LOAD_L2_TO_L2',
    schedule_interval=None,
    start_date=datetime(2024, 12, 22),
    catchup=False,
    default_args=default_args,
    tags=['data_warehouse', 'L2_to_L2'],
) as dag:

    # 1. Wait for L1 to L2 data load completion flag
    wait_for_l2_full_load = SqlSensor(
        task_id='wait_for_l2_full_load',
        conn_id='dwh',
        sql="SELECT * FROM md.dwh_flag WHERE flag_cd = 'l1_to_l2_load_successfull' AND bussines_date = CURRENT_DATE - 1",
        poke_interval=60,
        timeout=3600 * 24,
        mode='poke'
    )

    # 2. Generate load identifier
    get_load_id = PythonOperator(
        task_id='get_load_id',
        python_callable=get_load_id_callable
    )

    # 3. Register workflow session
    workflow_registration = PythonOperator(
        task_id='workflow_registration',
        python_callable=workflow_registration_callable
    )

    # 4. Wait for previous successful execution completion
    wait_for_success_end = ExternalTaskSensor(
        task_id='wait_for_success_end',
        external_dag_id='WF_MAIN_DATASETS_LOAD_L2_TO_L2',
        external_task_id='end',
        execution_delta=timedelta(days=1),
        poke_interval=100,
        timeout=3600 * 24,
        mode='poke'
    )

    # 5. Trigger session cleanup workflow
    run_sys_kill_all_session_pg = TriggerDagRunOperator(
        task_id='run_sys_kill_all_session_pg',
        trigger_dag_id='sys_kill_all_session_pg',
        wait_for_completion=True,
        poke_interval=60
    )

    # 6. Trigger data preparation for reports workflow
    run_wf_data_preparation_for_reports = TriggerDagRunOperator(
        task_id='run_wf_data_preparation_for_reports',
        trigger_dag_id='wf_data_preparation_for_reports',
        wait_for_completion=True,
        poke_interval=60
        # Note: pool and pool_slots are typically defined at the task level in the target DAG
    )

    # 7. Trigger client segmentation data load workflow
    load_ds_client_segmentation = TriggerDagRunOperator(
        task_id='load_ds_client_segmentation',
        trigger_dag_id='l1_to_l2_p_load_data_ds_client_segmentation_full',
        wait_for_completion=True,
        poke_interval=60
    )

    # 8. Send completion flag to SAP
    send_flg_to_sap = PythonOperator(
        task_id='send_flg_to_sap',
        python_callable=send_flg_to_sap_callable
    )

    # 9. Finalize workflow session
    end = PythonOperator(
        task_id='end',
        python_callable=end_workflow_callable,
        trigger_rule=TriggerRule.ALL_DONE
    )

    # 10. Notification on failure
    email_on_failure = EmailOperator(
        task_id='email_on_failure',
        to='test@gmail.com',
        subject='Airflow DAG Execution Failure',
        html_content='The workflow WF_MAIN_DATASETS_LOAD_L2_TO_L2 has failed.',
        trigger_rule=TriggerRule.ONE_FAILED
    )

    # Define Dependencies
    wait_for_l2_full_load >> get_load_id >> workflow_registration >> wait_for_success_end >> run_sys_kill_all_session_pg
    
    # Parallel branches after cleanup
    run_sys_kill_all_session_pg >> run_wf_data_preparation_for_reports >> end
    run_sys_kill_all_session_pg >> load_ds_client_segmentation >> send_flg_to_sap >> end
    
    # Failure notification
    end >> email_on_failure