import json
from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.trigger_dagrun import TriggerDagRunOperator
from airflow.sensors.external_task import ExternalTaskSensor
from airflow.sensors.sql import SqlSensor
from airflow.operators.email import EmailOperator
from airflow.utils.task_group import TaskGroup
from airflow.exceptions import AirflowSkipException

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 0,
    'start_date': datetime(2024, 12, 22),
}

def get_load_id_func(**context):
    import uuid
    load_id = str(uuid.uuid4())
    context['ti'].xcom_push(key='load_id', value=load_id)
    return load_id

def workflow_registration_func(**context):
    load_id = context['ti'].xcom_pull(task_ids='get_load_id', key='load_id')
    # Placeholder for actual registration logic
    print(f"Registering workflow session with load_id: {load_id}")
    return load_id

def end_func(**context):
    load_id = context['ti'].xcom_pull(task_ids='get_load_id', key='load_id')
    # Placeholder for finalization logic
    print(f"Finalizing workflow session with load_id: {load_id} as success")
    return load_id

def send_flg_to_sap_func(**context):
    # Placeholder for sending flag to SAP
    # In a real scenario, you would use requests or an SAP connector
    print("Sending completion flag to SAP system")
    return "Flag sent to SAP"

with DAG(
    dag_id='WF_MAIN_DATASETS_LOAD_L2_TO_L2',
    default_args=default_args,
    description='Main workflow for loading datasets from DWH L2 to L2 with segmentation processing and SAP integration',
    schedule_interval=None,
    catchup=False,
    tags=['data_warehouse', 'batch', 'mixed'],
) as dag:

    wait_for_l2_full_load = SqlSensor(
        task_id='wait_for_l2_full_load',
        conn_id='dwh',
        sql="SELECT 1 FROM md.dwh_flag WHERE flag_cd = 'l1_to_l2_load_successfull' AND bussines_date = CURRENT_DATE - INTERVAL '1 day'",
        poke_interval=60,
        mode='poke',
        timeout=3600,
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
        execution_delta=timedelta(days=1),
        poke_interval=100,
        mode='poke',
        timeout=3600,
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
        pool_slots=1,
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

    email_on_failure = EmailOperator(
        task_id='email_on_failure',
        to='test@gmail.com',
        subject='Airflow DAG Execution Failure',
        html_content='The DAG WF_MAIN_DATASETS_LOAD_L2_TO_L2 has failed.',
        trigger_rule='one_failed',
    )

    # Define dependencies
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