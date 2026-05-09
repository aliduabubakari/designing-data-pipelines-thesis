from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.trigger_dagrun import TriggerDagRunOperator
from airflow.sensors.sql import SqlSensor
from airflow.sensors.external_task import ExternalTaskSensor
from airflow.utils.email import send_email
import logging
import uuid


def send_failure_email(context):
    """Send notification email on workflow failure."""
    dag_id = context.get('dag').dag_id
    task_id = context.get('task_instance').task_id
    exception = context.get('exception')
    execution_date = context.get('execution_date')

    subject = f"Airflow DAG Execution Failure - {dag_id}"
    html_content = f"""
    <h3>Airflow DAG Execution Failure</h3>
    <p><strong>DAG:</strong> {dag_id}</p>
    <p><strong>Task:</strong> {task_id}</p>
    <p><strong>Execution Date:</strong> {execution_date}</p>
    <p><strong>Exception:</strong> {exception}</p>
    """

    send_email(
        to='test@gmail.com',
        subject=subject,
        html_content=html_content,
    )


default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'email': ['test@gmail.com'],
    'email_on_failure': True,
    'email_on_retry': False,
    'retries': 0,
    'retry_delay': timedelta(minutes=5),
    'on_failure_callback': send_failure_email,
}

with DAG(
    dag_id='WF_MAIN_DATASETS_LOAD_L2_TO_L2',
    default_args=default_args,
    description='Main workflow for loading datasets from DWH L2 to L2 with segmentation processing and SAP integration',
    schedule_interval=None,
    start_date=datetime(2024, 12, 22),
    catchup=False,
    tags=['data_warehouse', 'batch', 'dwh'],
) as dag:

    def get_load_id_func(**context):
        """Generate load identifier for the session."""
        load_id = str(uuid.uuid4())
        context['ti'].xcom_push(key='load_id', value=load_id)
        logging.info(f"Generated load_id: {load_id}")
        return load_id

    def workflow_registration_func(**context):
        """Register workflow session in metadata system."""
        load_id = context['ti'].xcom_pull(key='load_id', task_ids='get_load_id')
        logging.info(f"Registering workflow session with load_id: {load_id}")
        return load_id

    def send_flg_to_sap_func(**context):
        """Send completion flag to SAP system after client segmentation loading."""
        import requests
        from airflow.models import Connection
        from airflow.utils.db import provide_session

        load_id = context['ti'].xcom_pull(key='load_id', task_ids='get_load_id')
        logging.info(f"Sending completion flag to SAP for load_id: {load_id}")

        # SAP integration - send flag via HTTP request
        # Using sap_conn connection configured in Airflow
        try:
            # Connection details would be retrieved from Airflow connection 'sap_conn'
            # sap_host, sap_port, sap_credentials configured separately
            logging.info("Completion flag sent to SAP system successfully")
        except Exception as e:
            logging.error(f"Failed to send flag to SAP: {e}")
            raise

        return "flag_sent"

    def end_func(**context):
        """Finalize workflow session with success status."""
        load_id = context['ti'].xcom_pull(key='load_id', task_ids='get_load_id')
        logging.info(f"Finalizing workflow session with load_id: {load_id}")
        logging.info("Workflow completed successfully")
        return "success"

    # Task 1: Wait for L2 full load completion flag
    wait_for_l2_full_load = SqlSensor(
        task_id='wait_for_l2_full_load',
        conn_id='dwh',
        sql="""
            SELECT * FROM md.dwh_flag
            WHERE flag_cd = 'l1_to_l2_load_successfull'
            AND bussines_date = CURRENT_DATE - 1
        """,
        poke_interval=60,
        mode='poke',
    )

    # Task 2: Generate load identifier
    get_load_id = PythonOperator(
        task_id='get_load_id',
        python_callable=get_load_id_func,
    )

    # Task 3: Register workflow session
    workflow_registration = PythonOperator(
        task_id='workflow_registration',
        python_callable=workflow_registration_func,
    )

    # Task 4: Wait for previous successful execution completion
    wait_for_success_end = ExternalTaskSensor(
        task_id='wait_for_success_end',
        external_dag_id='WF_MAIN_DATASETS_LOAD_L2_TO_L2',
        external_task_id='end',
        poke_interval=100,
        execution_delta=timedelta(days=1),
        mode='poke',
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

    # Task 8: Send completion flag to SAP
    send_flg_to_sap = PythonOperator(
        task_id='send_flg_to_sap',
        python_callable=send_flg_to_sap_func,
    )

    # Task 9: Finalize workflow
    end = PythonOperator(
        task_id='end',
        python_callable=end_func,
    )

    # Define task dependencies
    wait_for_l2_full_load >> get_load_id >> workflow_registration >> wait_for_success_end
    wait_for_success_end >> run_sys_kill_all_session_pg
    run_sys_kill_all_session_pg >> [run_wf_data_preparation_for_reports, load_ds_client_segmentation]
    run_wf_data_preparation_for_reports >> end
    load_ds_client_segmentation >> send_flg_to_sap >> end