from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.empty import EmptyOperator
from airflow.sensors.sql import SqlSensor
from airflow.sensors.external_task import ExternalTaskSensor
from airflow.operators.trigger_dagrun import TriggerDagRunOperator
from airflow.operators.email import EmailOperator
from airflow.utils.task_group import TaskGroup
import requests
import logging

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'start_date': datetime(2024, 12, 22),
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 0,
}

def get_load_id_func(**context):
    """Generate load identifier for the session."""
    import uuid
    load_id = str(uuid.uuid4())
    context['ti'].xcom_push(key='load_id', value=load_id)
    logging.info(f"Generated load_id: {load_id}")
    return load_id

def workflow_registration_func(**context):
    """Register workflow session in metadata system."""
    load_id = context['ti'].xcom_pull(task_ids='get_load_id', key='load_id')
    logging.info(f"Registering workflow session with load_id: {load_id}")
    # Placeholder for actual registration logic
    return load_id

def end_func(**context):
    """Finalize workflow session with success status."""
    load_id = context['ti'].xcom_pull(task_ids='get_load_id', key='load_id')
    logging.info(f"Finalizing workflow session with load_id: {load_id}")
    # Placeholder for finalization logic
    return load_id

def send_flg_to_sap_func(**context):
    """Send completion flag to SAP system."""
    # Placeholder for actual SAP integration
    # In reality, this would query the view and send data to SAP
    logging.info("Sending completion flag to SAP system")
    # Example HTTP request to SAP API
    try:
        response = requests.post(
            'https://sap-api.example.com/flag',
            json={'status': 'complete'},
            timeout=30
        )
        response.raise_for_status()
        logging.info(f"SAP flag sent successfully: {response.status_code}")
    except Exception as e:
        logging.error(f"Failed to send flag to SAP: {e}")
        raise

with DAG(
    dag_id='WF_MAIN_DATASETS_LOAD_L2_TO_L2',
    default_args=default_args,
    description='Main workflow for loading datasets from DWH L2 to L2 with segmentation processing and SAP integration',
    schedule_interval=None,
    catchup=False,
    tags=['data_warehouse', 'batch', 'mixed'],
) as dag:

    start = EmptyOperator(task_id='start')
    
    # Wait for L1 to L2 data load completion flag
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
        timeout=24*60*60,  # 24 hours timeout
    )
    
    # Generate load identifier
    get_load_id = PythonOperator(
        task_id='get_load_id',
        python_callable=get_load_id_func,
    )
    
    # Register workflow session
    workflow_registration = PythonOperator(
        task_id='workflow_registration',
        python_callable=workflow_registration_func,
    )
    
    # Wait for previous successful execution completion
    wait_for_success_end = ExternalTaskSensor(
        task_id='wait_for_success_end',
        external_dag_id='WF_MAIN_DATASETS_LOAD_L2_TO_L2',
        external_task_id='end',
        allowed_states=['success'],
        execution_delta=timedelta(days=1),
        poke_interval=100,
        mode='poke',
        timeout=24*60*60,  # 24 hours timeout
    )
    
    # Trigger session cleanup workflow
    run_sys_kill_all_session_pg = TriggerDagRunOperator(
        task_id='run_sys_kill_all_session_pg',
        trigger_dag_id='sys_kill_all_session_pg',
        wait_for_completion=True,
        reset_dag_run=True,
    )
    
    # Parallel execution branch 1: Trigger data preparation for reports workflow
    run_wf_data_preparation_for_reports = TriggerDagRunOperator(
        task_id='run_wf_data_preparation_for_reports',
        trigger_dag_id='wf_data_preparation_for_reports',
        wait_for_completion=True,
        pool='dwh_l2',
        pool_slots=1,
        reset_dag_run=True,
    )
    
    # Parallel execution branch 2: Trigger client segmentation data load workflow
    load_ds_client_segmentation = TriggerDagRunOperator(
        task_id='load_ds_client_segmentation',
        trigger_dag_id='l1_to_l2_p_load_data_ds_client_segmentation_full',
        wait_for_completion=True,
        reset_dag_run=True,
    )
    
    # Send completion flag to SAP system
    send_flg_to_sap = PythonOperator(
        task_id='send_flg_to_sap',
        python_callable=send_flg_to_sap_func,
    )
    
    # Finalize workflow session
    end = PythonOperator(
        task_id='end',
        python_callable=end_func,
    )
    
    # Email notification on failure
    email_on_failure = EmailOperator(
        task_id='email_on_failure',
        to='test@gmail.com',
        subject='Airflow DAG Execution Failure',
        html_content="""
        <h3>Airflow DAG Execution Failed</h3>
        <p>DAG: WF_MAIN_DATASETS_LOAD_L2_TO_L2</p>
        <p>Execution Date: {{ ds }}</p>
        <p>Please check the Airflow logs for details.</p>
        """,
        trigger_rule='all_failed',
    )
    
    # Set up dependencies
    start >> wait_for_l2_full_load >> get_load_id >> workflow_registration >> wait_for_success_end
    
    wait_for_success_end >> run_sys_kill_all_session_pg
    
    run_sys_kill_all_session_pg >> run_wf_data_preparation_for_reports
    run_sys_kill_all_session_pg >> load_ds_client_segmentation
    
    load_ds_client_segmentation >> send_flg_to_sap
    
    run_wf_data_preparation_for_reports >> end
    send_flg_to_sap >> end
    
    end >> email_on_failure