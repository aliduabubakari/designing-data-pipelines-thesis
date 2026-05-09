from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.email import EmailOperator
from airflow.sensors.sql import SqlSensor
from airflow.sensors.external_task import ExternalTaskSensor
from airflow.operators.dummy import DummyOperator
from airflow.models import Variable
from airflow.utils.trigger_rule import TriggerRule
from airflow.providers.postgres.operators.postgres import PostgresOperator
from airflow.providers.http.operators.http import SimpleHttpOperator
from airflow.providers.http.sensors.http import HttpSensor
import uuid
import logging

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'start_date': datetime(2024, 12, 22),
    'email': ['test@gmail.com'],
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 0,
    'retry_delay': timedelta(minutes=5),
}

with DAG(
    dag_id='WF_MAIN_DATASETS_LOAD_L2_TO_L2',
    default_args=default_args,
    schedule_interval=None,
    catchup=False,
    description='Main workflow for loading datasets from DWH L2 to L2 with segmentation processing and SAP integration',
    tags=['data_warehouse', 'l2_to_l2', 'batch'],
) as dag:
    
    # Task 1: Wait for L1 to L2 data load completion flag
    wait_for_l2_full_load = SqlSensor(
        task_id='wait_for_l2_full_load',
        conn_id='dwh',
        sql="select * from md.dwh_flag where flag_cd = 'l1_to_l2_load_successfull' and bussines_date = current_date - 1",
        poke_interval=60,
        timeout=3600,
        mode='poke',
    )

    # Task 2: Generate load identifier for the session
    def get_load_id_callable(**context):
        load_id = str(uuid.uuid4())
        Variable.set(f"load_id_{context['ds']}", load_id)
        logging.info(f"Generated load_id: {load_id}")
        return load_id

    get_load_id = PythonOperator(
        task_id='get_load_id',
        python_callable=get_load_id_callable,
    )

    # Task 3: Register workflow session in metadata system
    def workflow_registration_callable(**context):
        load_id = Variable.get(f"load_id_{context['ds']}")
        logging.info(f"Registering workflow with load_id: {load_id}")
        # Placeholder for actual registration logic
        return True

    workflow_registration = PythonOperator(
        task_id='workflow_registration',
        python_callable=workflow_registration_callable,
    )

    # Task 4: Wait for previous successful execution completion
    wait_for_success_end = ExternalTaskSensor(
        task_id='wait_for_success_end',
        external_dag_id='WF_MAIN_DATASETS_LOAD_L2_TO_L2',
        external_task_id='end',
        allowed_states=['success'],
        failed_states=['failed', 'skipped'],
        execution_delta=timedelta(days=1),
        poke_interval=100,
        timeout=3600,
        mode='poke',
    )

    # Task 5: Trigger session cleanup workflow
    run_sys_kill_all_session_pg = PythonOperator(
        task_id='run_sys_kill_all_session_pg',
        python_callable=lambda **context: logging.info("Triggering sys_kill_all_session_pg workflow"),
        # In a real implementation, this would use TriggerDagRunOperator or similar
    )

    # Task 6: Trigger data preparation for reports workflow
    run_wf_data_preparation_for_reports = PythonOperator(
        task_id='run_wf_data_preparation_for_reports',
        python_callable=lambda **context: logging.info("Triggering wf_data_preparation_for_reports workflow"),
        pool='dwh_l2',
        pool_slots=1,
        # In a real implementation, this would use TriggerDagRunOperator or similar
    )

    # Task 7: Trigger client segmentation data load workflow
    load_ds_client_segmentation = PythonOperator(
        task_id='load_ds_client_segmentation',
        python_callable=lambda **context: logging.info("Triggering l1_to_l2_p_load_data_ds_client_segmentation_full workflow"),
        # In a real implementation, this would use TriggerDagRunOperator or similar
    )

    # Task 8: Send completion flag to SAP system
    def send_flg_to_sap_callable(**context):
        load_id = Variable.get(f"load_id_{context['ds']}")
        logging.info(f"Sending flag to SAP for load_id: {load_id}")
        # Placeholder for actual SAP integration logic
        # This would typically involve querying wk_export.ds_client_segmentation_last_v
        # and sending data to SAP via HTTP API
        return True

    send_flg_to_sap = PythonOperator(
        task_id='send_flg_to_sap',
        python_callable=send_flg_to_sap_callable,
    )

    # Task 9: Finalize workflow session with success status
    def end_callable(**context):
        load_id = Variable.get(f"load_id_{context['ds']}")
        logging.info(f"Finalizing workflow with load_id: {load_id}")
        # Placeholder for actual finalization logic
        return True

    end = PythonOperator(
        task_id='end',
        python_callable=end_callable,
    )

    # Task 10: Send notification email on workflow failure
    email_on_failure = EmailOperator(
        task_id='email_on_failure',
        to='test@gmail.com',
        subject='Airflow DAG Execution Failure',
        html_content='<p>The DAG WF_MAIN_DATASETS_LOAD_L2_TO_L2 has failed. Please check the logs for details.</p>',
        trigger_rule=TriggerRule.ONE_FAILED,
    )

    # Define dependencies
    wait_for_l2_full_load >> get_load_id
    get_load_id >> workflow_registration
    workflow_registration >> wait_for_success_end
    wait_for_success_end >> run_sys_kill_all_session_pg
    run_sys_kill_all_session_pg >> [run_wf_data_preparation_for_reports, load_ds_client_segmentation]
    load_ds_client_segmentation >> send_flg_to_sap
    run_wf_data_preparation_for_reports >> end
    send_flg_to_sap >> end
    end >> email_on_failure