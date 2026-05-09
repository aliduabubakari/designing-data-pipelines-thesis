import datetime
import logging
from typing import Any, Dict

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.empty import EmptyOperator
from airflow.sensors.external_task import ExternalTaskSensor
from airflow.sensors.sql import SqlSensor
from airflow.operators.trigger_dagrun import TriggerDagRunOperator
from airflow.utils.email import send_email
from airflow.exceptions import AirflowException

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'start_date': datetime.datetime(2024, 12, 22),
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 0,
}

def get_load_id_func(**context) -> str:
    """
    Generate load identifier for the session.
    """
    import uuid
    load_id = str(uuid.uuid4())
    context['ti'].xcom_push(key='load_id', value=load_id)
    logging.info(f"Generated load_id: {load_id}")
    return load_id

def workflow_registration_func(**context) -> None:
    """
    Register workflow session in metadata system.
    """
    load_id = context['ti'].xcom_pull(task_ids='get_load_id', key='load_id')
    if not load_id:
        raise AirflowException("load_id not found")
    # Implement actual registration logic here
    logging.info(f"Registering workflow session with load_id: {load_id}")
    # Placeholder for registration logic
    # Example: insert into metadata table
    return None

def end_func(**context) -> None:
    """
    Finalize workflow session with success status.
    """
    load_id = context['ti'].xcom_pull(task_ids='get_load_id', key='load_id')
    if not load_id:
        raise AirflowException("load_id not found")
    # Implement finalization logic here
    logging.info(f"Finalizing workflow session with load_id: {load_id} as successful")
    # Placeholder for finalization logic
    return None

def send_flg_to_sap_func(**context) -> None:
    """
    Send completion flag to SAP system after client segmentation loading completes.
    """
    # In a real implementation, this would query the view and send data to SAP
    # For now, we'll log the action
    logging.info("Sending completion flag to SAP system")
    # Placeholder for SAP integration logic
    # Example: HTTP POST to SAP API
    return None

def email_on_failure_func(context: Dict[str, Any]) -> None:
    """
    Send notification email on workflow failure.
    """
    dag_id = context['dag'].dag_id
    task_id = context['task_instance'].task_id
    execution_date = context['execution_date']
    exception = context.get('exception', 'Unknown error')

    subject = f"Airflow DAG Execution Failure - {dag_id}"
    body = f"""
    DAG: {dag_id}
    Task: {task_id}
    Execution Date: {execution_date}
    Exception: {exception}
    """
    send_email(
        to='test@gmail.com',
        subject=subject,
        html_content=body
    )

with DAG(
    dag_id='WF_MAIN_DATASETS_LOAD_L2_TO_L2',
    default_args=default_args,
    description='Main workflow for loading datasets from DWH L2 to L2 with segmentation processing and SAP integration',
    schedule_interval=None,
    catchup=False,
    on_failure_callback=email_on_failure_func,
    tags=['data_warehouse', 'batch', 'mixed'],
) as dag:

    # Start dummy operator
    start = EmptyOperator(task_id='start')

    # Step 4: Wait for L1 to L2 data load completion flag
    wait_for_l2_full_load = SqlSensor(
        task_id='wait_for_l2_full_load',
        conn_id='dwh',
        sql="""
            SELECT 1 
            FROM md.dwh_flag 
            WHERE flag_cd = 'l1_to_l2_load_successfull' 
            AND bussines_date = CURRENT_DATE - INTERVAL '1 day'
        """,
        poke_interval=60,
        mode='poke',
        timeout=24 * 60 * 60,  # 24 hours timeout
    )

    # Step 1: Generate load identifier
    get_load_id = PythonOperator(
        task_id='get_load_id',
        python_callable=get_load_id_func,
    )

    # Step 2: Register workflow session
    workflow_registration = PythonOperator(
        task_id='workflow_registration',
        python_callable=workflow_registration_func,
    )

    # Step 5: Wait for previous successful execution completion
    wait_for_success_end = ExternalTaskSensor(
        task_id='wait_for_success_end',
        external_dag_id='WF_MAIN_DATASETS_LOAD_L2_TO_L2',
        external_task_id='end',
        execution_delta=datetime.timedelta(days=1),
        poke_interval=100,
        mode='poke',
        timeout=24 * 60 * 60,  # 24 hours timeout
        allowed_states=['success'],
    )

    # Step 6: Trigger session cleanup workflow
    run_sys_kill_all_session_pg = TriggerDagRunOperator(
        task_id='run_sys_kill_all_session_pg',
        trigger_dag_id='sys_kill_all_session_pg',
        wait_for_completion=True,
        reset_dag_run=True,
    )

    # Step 9: Trigger client segmentation data load workflow
    load_ds_client_segmentation = TriggerDagRunOperator(
        task_id='load_ds_client_segmentation',
        trigger_dag_id='l1_to_l2_p_load_data_ds_client_segmentation_full',
        wait_for_completion=True,
        reset_dag_run=True,
    )

    # Step 10: Send completion flag to SAP system
    send_flg_to_sap = PythonOperator(
        task_id='send_flg_to_sap',
        python_callable=send_flg_to_sap_func,
    )

    # Step 7: Trigger data preparation for reports workflow
    run_wf_data_preparation_for_reports = TriggerDagRunOperator(
        task_id='run_wf_data_preparation_for_reports',
        trigger_dag_id='wf_data_preparation_for_reports',
        wait_for_completion=True,
        reset_dag_run=True,
        pool='dwh_l2',
        pool_slots=1,
    )

    # Step 3: Finalize workflow session
    end = PythonOperator(
        task_id='end',
        python_callable=end_func,
    )

    # End dummy operator
    final_end = EmptyOperator(task_id='final_end')

    # Set up dependencies
    start >> wait_for_l2_full_load >> get_load_id >> workflow_registration >> wait_for_success_end
    wait_for_success_end >> run_sys_kill_all_session_pg
    
    # Parallel branches after cleanup
    run_sys_kill_all_session_pg >> load_ds_client_segmentation
    run_sys_kill_all_session_pg >> run_wf_data_preparation_for_reports
    
    # Client segmentation branch
    load_ds_client_segmentation >> send_flg_to_sap >> end
    
    # Data preparation branch
    run_wf_data_preparation_for_reports >> end
    
    # Finalize
    end >> final_end