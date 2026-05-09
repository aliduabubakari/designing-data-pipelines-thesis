from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.common.sql.sensors.sql import SqlSensor
from airflow.sensors.external_task import ExternalTaskSensor
from airflow.operators.trigger_dagrun import TriggerDagRunOperator
from airflow.operators.empty import EmptyOperator
from airflow.utils.email import send_email

def get_load_id_func(**context):
    # Logic to generate load identifier
    load_id = f"LOAD_{datetime.now().strftime('%Y%m%d%H%M%S')}"
    context['ti'].xcom_push(key='load_id', value=load_id)
    return load_id

def workflow_registration_func(**context):
    load_id = context['ti'].xcom_pull(task_ids='get_load_id', key='load_id')
    # Logic to register workflow session in metadata system
    print(f"Registering workflow for load_id: {load_id}")

def end_func(**context):
    load_id = context['ti'].xcom_pull(task_ids='get_load_id', key='load_id')
    # Logic to finalize workflow session with success status
    print(f"Finalizing workflow for load_id: {load_id}")

def send_flg_to_sap_func(**context):
    # Logic to send completion flag to SAP system
    # Uses table: wk_export.ds_client_segmentation_last_v
    print("Sending flag to SAP system via sap_conn")

def on_failure_callback(context):
    subject = "Airflow DAG Execution Failure"
    body = f"DAG {context.get('dag').dag_id} failed. Check logs for details."
    recipients = ["test@gmail.com"]
    send_email(to=recipients, subject=subject, html_content=body)

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'start_date': datetime(2024, 12, 22),
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 0,
}

with DAG(
    dag_id='WF_MAIN_DATASETS_LOAD_L2_TO_L2',
    default_args=default_args,
    description='Main workflow for loading datasets from DWH L2 to L2 with segmentation processing and SAP integration',
    schedule_interval=None,
    catchup=False,
    on_failure_callback=on_failure_callback,
    tags=['data_warehouse'],
) as dag:

    wait_for_l2_full_load = SqlSensor(
        task_id='wait_for_l2_full_load',
        conn_id='dwh',
        sql="""
            SELECT 1 FROM md.dwh_flag 
            WHERE flag_cd = 'l1_to_l2_load_successfull' 
            AND bussines_date = CURRENT_DATE - 1
        """,
        poke_interval=60,
        timeout=3600
    )

    get_load_id = PythonOperator(
        task_id='get_load_id',
        python_callable=get_load_id_func,
    )

    workflow_registration = PythonOperator(
        task_id='workflow_registration',
        python_callable=workflow_registration_func,
    )

    wait_for_success_end = ExternalTaskSensor(
        task_id='wait_for_success_end',
        external_dag_id='WF_MAIN_DATASETS_LOAD_L2_TO_L2',
        external_task_id='end',
        allowed_states=['success'],
        poke_interval=100,
        execution_delta=timedelta(days=1),
    )

    run_sys_kill_all_session_pg = TriggerDagRunOperator(
        task_id='run_sys_kill_all_session_pg',
        trigger_dag_id='sys_kill_all_session_pg',
        wait_for_completion=True,
    )

    run_wf_data_preparation_for_reports = TriggerDagRunOperator(
        task_id='run_wf_data_preparation_for_reports',
        trigger_dag_id='wf_data_preparation_for_reports',
        wait_for_completion=True,
        pool='dwh_l2',
        # Note: Airflow TriggerDagRunOperator doesn't have a direct 'pool_slots' param, 
        # but the task itself can be assigned to a pool.
    )

    load_ds_client_segmentation = TriggerDagRunOperator(
        task_id='load_ds_client_segmentation',
        trigger_dag_id='l1_to_l2_p_load_data_ds_client_segmentation_full',
        wait_for_completion=True,
    )

    send_flg_to_sap = PythonOperator(
        task_id='send_flg_to_sap',
        python_callable=send_flg_to_sap_func,
    )

    end = PythonOperator(
        task_id='end',
        python_callable=end_func,
    )

    # The 'email_on_failure' is handled by the DAG-level on_failure_callback
    # We use an EmptyOperator to represent the logical 'end' node in the dependency graph
    # as per the description 'end -> email_on_failure' (where email is a trigger condition)
    final_node = EmptyOperator(task_id='final_node_marker')

    # Dependencies
    wait_for_l2_full_load >> get_load_id >> workflow_registration >> wait_for_success_end >> run_sys_kill_all_session_pg
    
    # Parallel branches after cleanup
    run_sys_kill_all_session_pg >> run_wf_data_preparation_for_reports >> final_node
    run_sys_kill_all_session_pg >> load_ds_client_segmentation >> send_flg_to_sap >> final_node
    
    # The 'end' task is part of the external sensor check, but also a task in this DAG
    # Based on the description: workflow_registration -> wait_for_success_end
    # And the description says 'end' is a step.
    # We link the end task to the final node to satisfy the topology.
    end >> final_node