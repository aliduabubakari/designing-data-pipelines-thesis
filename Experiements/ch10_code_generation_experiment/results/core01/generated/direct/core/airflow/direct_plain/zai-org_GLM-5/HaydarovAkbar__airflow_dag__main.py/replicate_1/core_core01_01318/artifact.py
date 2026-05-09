"""
WF_MAIN_DATASETS_LOAD_L2_TO_L2

Main workflow for loading datasets from DWH L2 to L2 with segmentation processing and SAP integration.
Includes wait conditions, parallel execution, and failure notifications.
"""

from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.sensors.sql import SqlSensor
from airflow.sensors.external_task import ExternalTaskSensor
from airflow.operators.trigger_dagrun import TriggerDagRunOperator


def send_failure_email(context):
    """Send notification email on workflow failure."""
    from airflow.utils.email import send_email
    
    dag_id = context.get('dag').dag_id
    task_id = context.get('task_instance').task_id
    execution_date = context.get('execution_date')
    exception = context.get('exception')
    
    subject = f"Airflow DAG Execution Failure - {dag_id}"
    html_content = f"""
    <h2>Airflow DAG Execution Failed</h2>
    <p><b>DAG:</b> {dag_id}</p>
    <p><b>Task:</b> {task_id}</p>
    <p><b>Execution Date:</b> {execution_date}</p>
    <p><b>Exception:</b> {exception}</p>
    """
    
    send_email(
        to=['test@gmail.com'],
        subject=subject,
        html_content=html_content,
    )


def get_load_id(**context):
    """Generate load identifier for the session."""
    import uuid
    load_id = str(uuid.uuid4())
    context['ti'].xcom_push(key='load_id', value=load_id)
    print(f"Generated load_id: {load_id}")
    return load_id


def workflow_registration(**context):
    """Register workflow session in metadata system."""
    load_id = context['ti'].xcom_pull(key='load_id', task_ids='get_load_id')
    print(f"Registering workflow session with load_id: {load_id}")
    return load_id


def end_workflow(**context):
    """Finalize workflow session with success status."""
    load_id = context['ti'].xcom_pull(key='load_id', task_ids='get_load_id')
    print(f"Finalizing workflow session with load_id: {load_id}")
    return load_id


def send_flg_to_sap(**context):
    """Send completion flag to SAP system after client segmentation loading."""
    from airflow.providers.postgres.hooks.postgres import PostgresHook
    
    load_id = context['ti'].xcom_pull(key='load_id', task_ids='get_load_id')
    
    # Query the client segmentation view
    postgres_hook = PostgresHook(postgres_conn_id='dwh')
    records = postgres_hook.get_records(
        "SELECT * FROM wk_export.ds_client_segmentation_last_v LIMIT 1"
    )
    
    print(f"Sending completion flag to SAP for load_id: {load_id}")
    print(f"Records from segmentation view: {records}")
    
    return True


default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'email': ['test@gmail.com'],
    'email_on_failure': True,
    'email_on_retry': False,
    'retries': 0,
    'start_date': datetime(2024, 12, 22),
    'on_failure_callback': send_failure_email,
}

with DAG(
    dag_id='WF_MAIN_DATASETS_LOAD_L2_TO_L2',
    default_args=default_args,
    schedule_interval=None,
    catchup=False,
    tags=['data_warehouse', 'batch', 'dwh_l2'],
) as dag:
    
    # Task 1: Wait for L2 full load completion flag
    wait_for_l2_full_load = SqlSensor(
        task_id='wait_for_l2_full_load',
        conn_id='dwh',
        sql="""
            SELECT 1 FROM md.dwh_flag 
            WHERE flag_cd = 'l1_to_l2_load_successfull' 
            AND bussines_date = current_date - 1
            LIMIT 1
        """,
        poke_interval=60,
    )
    
    # Task 2: Generate load identifier
    get_load_id_task = PythonOperator(
        task_id='get_load_id',
        python_callable=get_load_id,
    )
    
    # Task 3: Register workflow session
    workflow_registration_task = PythonOperator(
        task_id='workflow_registration',
        python_callable=workflow_registration,
    )
    
    # Task 4: Wait for previous successful execution completion
    wait_for_success_end = ExternalTaskSensor(
        task_id='wait_for_success_end',
        external_dag_id='WF_MAIN_DATASETS_LOAD_L2_TO_L2',
        external_task_id='end',
        poke_interval=100,
        execution_delta=timedelta(days=1),
    )
    
    # Task 5: Trigger session cleanup workflow
    run_sys_kill_all_session_pg = TriggerDagRunOperator(
        task_id='run_sys_kill_all_session_pg',
        trigger_dag_id='sys_kill_all_session_pg',
        wait_for_completion=True,
    )
    
    # Task 6: Trigger data preparation for reports workflow
    run_wf_data_preparation_for_reports = TriggerDagRunOperator(
        task_id='run_wf_data_preparation_for_reports',
        trigger_dag_id='wf_data_preparation_for_reports',
        wait_for_completion=True,
        pool='dwh_l2',
    )
    
    # Task 7: Trigger client segmentation data load workflow
    load_ds_client_segmentation = TriggerDagRunOperator(
        task_id='load_ds_client_segmentation',
        trigger_dag_id='l1_to_l2_p_load_data_ds_client_segmentation_full',
        wait_for_completion=True,
    )
    
    # Task 8: Send completion flag to SAP system
    send_flg_to_sap_task = PythonOperator(
        task_id='send_flg_to_sap',
        python_callable=send_flg_to_sap,
    )
    
    # Task 9: Finalize workflow session
    end_task = PythonOperator(
        task_id='end',
        python_callable=end_workflow,
    )
    
    # Define task dependencies
    wait_for_l2_full_load >> get_load_id_task
    get_load_id_task >> workflow_registration_task
    workflow_registration_task >> wait_for_success_end
    wait_for_success_end >> run_sys_kill_all_session_pg
    run_sys_kill_all_session_pg >> [run_wf_data_preparation_for_reports, load_ds_client_segmentation]
    load_ds_client_segmentation >> send_flg_to_sap_task
    run_wf_data_preparation_for_reports >> end_task
    send_flg_to_sap_task >> end_task