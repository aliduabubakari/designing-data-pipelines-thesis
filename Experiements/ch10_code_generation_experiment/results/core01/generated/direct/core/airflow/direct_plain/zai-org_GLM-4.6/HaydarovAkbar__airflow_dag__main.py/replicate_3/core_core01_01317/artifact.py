from __future__ import annotations

import pendulum
from datetime import timedelta

from airflow.models.dag import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.email import EmailOperator
from airflow.sensors.sql import SqlSensor
from airflow.sensors.external_task import ExternalTaskSensor
from airflow.models.trigger import TriggerRule
from airflow.providers.postgres.operators.postgres import PostgresOperator
from airflow.operators.trigger_dagrun import TriggerDagRunOperator
from airflow.utils.task_group import TaskGroup

default_args = {
    "owner": "airflow",
    "depends_on_past": False,
    "start_date": pendulum.datetime(2024, 12, 22, tz="UTC"),
    "email_on_failure": False,
    "email_on_retry": False,
    "retries": 0,
}

with DAG(
    dag_id="WF_MAIN_DATASETS_LOAD_L2_TO_L2",
    default_args=default_args,
    schedule_interval=None,
    catchup=False,
    description="Main workflow for loading datasets from DWH L2 to L2 with segmentation processing and SAP integration",
    tags=["data_warehouse", "batch"],
) as dag:
    
    def get_load_id_callable(**context):
        """Generate load identifier for the session"""
        import uuid
        load_id = str(uuid.uuid4())
        context["ti"].xcom_push(key="load_id", value=load_id)
        return load_id

    def workflow_registration_callable(**context):
        """Register workflow session in metadata system"""
        load_id = context["ti"].xcom_pull(task_ids="get_load_id", key="load_id")
        # Placeholder for workflow registration logic
        print(f"Registering workflow with load_id: {load_id}")
        return True

    def end_callable(**context):
        """Finalize workflow session with success status"""
        load_id = context["ti"].xcom_pull(task_ids="get_load_id", key="load_id")
        # Placeholder for workflow finalization logic
        print(f"Finalizing workflow with load_id: {load_id}")
        return True

    def send_flg_to_sap_callable(**context):
        """Send completion flag to SAP system after client segmentation loading completes"""
        import requests
        
        # Placeholder for SAP API call
        sap_url = "https://sap.example.com/api/flag"
        payload = {
            "flag": "client_segmentation_complete",
            "source_table": "wk_export.ds_client_segmentation_last_v",
            "timestamp": context["ds"]
        }
        
        try:
            response = requests.post(sap_url, json=payload, timeout=30)
            response.raise_for_status()
            print("Flag sent to SAP successfully")
            return True
        except Exception as e:
            print(f"Failed to send flag to SAP: {str(e)}")
            raise

    # Step 1: Wait for L1 to L2 data load completion flag
    wait_for_l2_full_load = SqlSensor(
        task_id="wait_for_l2_full_load",
        conn_id="dwh",
        sql="select * from md.dwh_flag where flag_cd = 'l1_to_l2_load_successfull' and bussines_date = current_date - 1",
        poke_interval=60,
        timeout=3600,
        mode="poke",
    )

    # Step 2: Generate load identifier
    get_load_id = PythonOperator(
        task_id="get_load_id",
        python_callable=get_load_id_callable,
    )

    # Step 3: Register workflow session
    workflow_registration = PythonOperator(
        task_id="workflow_registration",
        python_callable=workflow_registration_callable,
    )

    # Step 4: Wait for previous successful execution completion
    wait_for_success_end = ExternalTaskSensor(
        task_id="wait_for_success_end",
        external_dag_id="WF_MAIN_DATASETS_LOAD_L2_TO_L2",
        external_task_id="end",
        allowed_states=["success"],
        failed_states=["failed", "skipped"],
        execution_delta=timedelta(days=1),
        poke_interval=100,
        timeout=3600,
        mode="poke",
    )

    # Step 5: Trigger session cleanup workflow
    run_sys_kill_all_session_pg = TriggerDagRunOperator(
        task_id="run_sys_kill_all_session_pg",
        trigger_dag_id="sys_kill_all_session_pg",
        wait_for_completion=True,
        allowed_states=["success"],
        failed_states=["failed", "skipped"],
    )

    # Step 6: Trigger data preparation for reports workflow
    run_wf_data_preparation_for_reports = TriggerDagRunOperator(
        task_id="run_wf_data_preparation_for_reports",
        trigger_dag_id="wf_data_preparation_for_reports",
        wait_for_completion=True,
        allowed_states=["success"],
        failed_states=["failed", "skipped"],
        pool="dwh_l2",
        pool_slots=1,
    )

    # Step 7: Trigger client segmentation data load workflow
    load_ds_client_segmentation = TriggerDagRunOperator(
        task_id="load_ds_client_segmentation",
        trigger_dag_id="l1_to_l2_p_load_data_ds_client_segmentation_full",
        wait_for_completion=True,
        allowed_states=["success"],
        failed_states=["failed", "skipped"],
    )

    # Step 8: Send completion flag to SAP
    send_flg_to_sap = PythonOperator(
        task_id="send_flg_to_sap",
        python_callable=send_flg_to_sap_callable,
    )

    # Step 9: Finalize workflow session
    end = PythonOperator(
        task_id="end",
        python_callable=end_callable,
        trigger_rule=TriggerRule.ALL_DONE,
    )

    # Step 10: Send notification email on workflow failure
    email_on_failure = EmailOperator(
        task_id="email_on_failure",
        to="test@gmail.com",
        subject="Airflow DAG Execution Failure",
        html_content="""
        <h3>DAG Execution Failed</h3>
        <p>The DAG <strong>{{ dag.dag_id }}</strong> has failed.</p>
        <p>Execution Date: {{ ds }}</p>
        <p>Task: {{ task.task_id }}</p>
        <p>Please check the Airflow logs for more details.</p>
        """,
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