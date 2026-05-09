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
    print("Sending completion flag to SAP system via sap_conn")

def on_failure_callback(context):
    subject = "Airflow DAG Execution Failure"
    recipients = ["test@gmail.com"]
    body = f"DAG {context.get('dag').dag_id} failed. Task: {context.get('task_instance').task_id}"
    send_email(to=recipients, subject=subject, html_content=body)

default_args = {
    'owner': 'data_warehouse',
    'depends_on_past': False,
    'start_date': datetime(2024, 12, 22),
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 0,
    'on_failure_callback': on_failure_callback
}

with DAG(
    dag_id='WF_MAIN_DATASETS_LOAD_L2_TO_L2',
    default_args=default_args,
    description='Main workflow for loading datasets from DWH L2 to L2 with segmentation processing and SAP integration',
    schedule_interval=None,
    catchup=False,
    tags=['data_warehouse'],
) as dag:

    # 4. wait_for_l2_full_load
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

    # 1. get_load_id
    get_load_id = PythonOperator(
        task_id='get_load_id',
        python_callable=get_load_id_func,
    )

    # 2. workflow_registration
    workflow_registration = PythonOperator(
        task_id='workflow_registration',
        python_callable=workflow_registration_func,
    )

    # 5. wait_for_success_end
    wait_for_success_end = ExternalTaskSensor(
        task_id='wait_for_success_end',
        external_dag_id='WF_MAIN_DATASETS_LOAD_L2_TO_L2',
        external_task_id='end',
        allowed_states=['success'],
        poke_interval=100,
        execution_delta=timedelta(days=1),
    )

    # 6. run_sys_kill_all_session_pg
    run_sys_kill_all_session_pg = TriggerDagRunOperator(
        task_id='run_sys_kill_all_session_pg',
        trigger_dag_id='sys_kill_all_session_pg',
        wait_for_completion=True,
    )

    # 7. run_wf_data_preparation_for_reports
    run_wf_data_preparation_for_reports = TriggerDagRunOperator(
        task_id='run_wf_data_preparation_for_reports',
        trigger_dag_id='wf_data_preparation_for_reports',
        wait_for_completion=True,
        # Note: pool and pool_slots are handled at the task level in Airflow
        # but TriggerDagRunOperator doesn't natively support pool_slots for the triggered DAG.
        # We apply the pool to the operator itself.
        pool='dwh_l2'
    )

    # 9. load_ds_client_segmentation
    load_ds_client_segmentation = TriggerDagRunOperator(
        task_id='load_ds_client_segmentation',
        trigger_dag_id='l1_to_l2_p_load_data_ds_client_segmentation_full',
        wait_for_completion=True,
    )

    # 10. send_flg_to_sap
    send_flg_to_sap = PythonOperator(
        task_id='send_flg_to_sap',
        python_callable=send_flg_to_sap_func,
    )

    # 3. end
    end = PythonOperator(
        task_id='end',
        python_callable=end_func,
    )

    # 8. email_on_failure (Handled via on_failure_callback in default_args)
    # We define an explicit task for visual representation if needed, 
    # but the requirement asks for the mechanism 'notification'.
    # In Airflow, failure notifications are typically handled via callbacks.
    email_on_failure = EmptyOperator(
        task_id='email_on_failure'
    )

    # Dependencies
    wait_for_l2_full_load >> get_load_id >> workflow_registration >> wait_for_success_end
    wait_for_success_end >> run_sys_kill_all_session_pg
    
    run_sys_kill_all_session_pg >> run_wf_data_preparation_for_reports >> end
    run_sys_kill_all_session_pg >> load_ds_client_segmentation >> send_flg_to_sap >> end
    
    # The requirement says "end -> email_on_failure". 
    # Since email_on_failure is a notification on failure, 
    # we represent the logical flow.
    end >> email_on_failure