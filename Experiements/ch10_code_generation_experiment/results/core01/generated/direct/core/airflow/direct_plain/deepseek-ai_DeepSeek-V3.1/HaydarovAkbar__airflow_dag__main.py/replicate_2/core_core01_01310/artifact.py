from datetime import datetime
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.empty import EmptyOperator
from airflow.sensors.sql import SqlSensor
from airflow.sensors.external_task import ExternalTaskSensor
from airflow.providers.http.operators.http import SimpleHttpOperator
from airflow.providers.postgres.operators.postgres import PostgresOperator
from airflow.exceptions import AirflowSkipException
from airflow.utils.email import send_email
from airflow.models import Variable
import requests

default_args = {
    'owner': 'airflow',
    'start_date': datetime(2024, 12, 22),
    'retries': 0
}

def get_load_id_func(**context):
    load_id = f"load_{datetime.now().strftime('%Y%m%d_%H%M%S')}"
    context['ti'].xcom_push(key='load_id', value=load_id)
    return load_id

def workflow_registration_func(**context):
    load_id = context['ti'].xcom_pull(key='load_id')
    # Placeholder for workflow registration logic
    print(f"Registering workflow with load_id: {load_id}")

def end_func(**context):
    load_id = context['ti'].xcom_pull(key='load_id')
    # Placeholder for finalization logic
    print(f"Finalizing workflow with load_id: {load_id}")

def send_flg_to_sap_func(**context):
    # Placeholder for sending flag to SAP
    # In a real scenario, this would use the SAP connection and the data from wk_export.ds_client_segmentation_last_v
    print("Sending completion flag to SAP")

def email_on_failure_func(context):
    subject = "Airflow DAG Execution Failure"
    recipients = "test@gmail.com"
    send_email(to=recipients, subject=subject, html_content="The DAG WF_MAIN_DATASETS_LOAD_L2_TO_L2 has failed.")

with DAG(
    'WF_MAIN_DATASETS_LOAD_L2_TO_L2',
    default_args=default_args,
    schedule_interval=None,
    catchup=False,
    on_failure_callback=email_on_failure_func
) as dag:

    wait_for_l2_full_load = SqlSensor(
        task_id='wait_for_l2_full_load',
        conn_id='dwh',
        sql="SELECT * FROM md.dwh_flag WHERE flag_cd = 'l1_to_l2_load_successfull' AND bussines_date = current_date - 1",
        poke_interval=60,
        mode='poke'
    )

    get_load_id = PythonOperator(
        task_id='get_load_id',
        python_callable=get_load_id_func,
        provide_context=True
    )

    workflow_registration = PythonOperator(
        task_id='workflow_registration',
        python_callable=workflow_registration_func,
        provide_context=True
    )

    wait_for_success_end = ExternalTaskSensor(
        task_id='wait_for_success_end',
        external_dag_id='WF_MAIN_DATASETS_LOAD_L2_TO_L2',
        external_task_id='end',
        allowed_states=['success'],
        poke_interval=100,
        execution_delta={'days': 1}
    )

    run_sys_kill_all_session_pg = PostgresOperator(
        task_id='run_sys_kill_all_session_pg',
        postgres_conn_id='dwh',
        sql="SELECT pg_terminate_backend(pid) FROM pg_stat_activity;",
        autocommit=True
    )

    run_wf_data_preparation_for_reports = PostgresOperator(
        task_id='run_wf_data_preparation_for_reports',
        postgres_conn_id='dwh',
        sql="CALL wf_data_preparation_for_reports();",
        pool='dwh_l2',
        pool_slots=1
    )

    load_ds_client_segmentation = PostgresOperator(
        task_id='load_ds_client_segmentation',
        postgres_conn_id='dwh',
        sql="CALL l1_to_l2_p_load_data_ds_client_segmentation_full();"
    )

    send_flg_to_sap = PythonOperator(
        task_id='send_flg_to_sap',
        python_callable=send_flg_to_sap_func,
        provide_context=True
    )

    end = PythonOperator(
        task_id='end',
        python_callable=end_func,
        provide_context=True
    )

    email_on_failure = PythonOperator(
        task_id='email_on_failure',
        python_callable=lambda: None,
        trigger_rule='one_failed'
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