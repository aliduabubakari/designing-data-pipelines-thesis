from __future__ import annotations

import pendulum
from datetime import timedelta

from airflow.models.dag import DAG
from airflow.operators.python import PythonOperator
from airflow.sensors.sql import SqlSensor
from airflow.sensors.external_task import ExternalTaskSensor
from airflow.operators.trigger_dagrun import TriggerDagRunOperator
from airflow.operators.email import EmailOperator
from airflow.utils.trigger_rule import TriggerRule


def get_load_id_callable(**context):
    """Generate load identifier for the session"""
    import uuid
    load_id = str(uuid.uuid4())
    context['ti'].xcom_push(key='load_id', value=load_id)
    print(f"Generated load_id: {load_id}")
    return load_id


def workflow_registration_callable(**context):
    """Register workflow session in metadata system"""
    load_id = context['ti'].xcom_pull(task_ids='get_load_id', key='load_id')
    print(f"Registering workflow with load_id: {load_id}")
    # Implementation would insert into metadata tables
    return True


def end_callable(**context):
    """Finalize workflow session with success status"""
    load_id = context['ti'].xcom_pull(task_ids='get_load_id', key='load_id')
    print(f"Finalizing workflow with load_id: {load_id}")
    # Implementation would update workflow status to success
    return True


def send_flg_to_sap_callable(**context):
    """Send completion flag to SAP system after client segmentation loading completes"""
    import requests
    
    # Get data from the client segmentation view
    print("Reading data from wk_export.ds_client_segmentation_last_v")
    
    # Send flag to SAP system
    sap_url = "http://sap-system/api/flag"
    payload = {
        "flag": "client_segmentation_complete",
        "source": "airflow_dag",
        "timestamp": pendulum.now().isoformat()
    }
    
    try:
        response = requests.post(sap_url, json=payload, timeout=30)
        response.raise_for_status()
        print(f"Successfully sent flag to SAP: {response.status_code}")
        return True
    except Exception as e:
        print(f"Failed to send flag to SAP: {str(e)}")
        raise


with DAG(
    dag_id="WF_MAIN_DATASETS_LOAD_L2_TO_L2",
    start_date=pendulum.datetime(2024, 12, 22, tz="UTC"),
    schedule_interval=None,
    catchup=False,
    tags=["data_warehouse", "dwh_l2"],
    default_args={
        "retries": 0,
        "owner": "data_warehouse_team",
    },
) as dag:
    
    wait_for_l2_full_load = SqlSensor(
        task_id="wait_for_l2_full_load",
        conn_id="dwh",
        sql="select * from md.dwh_flag where flag_cd = 'l1_to_l2_load_successfull' and bussines_date = current_date - 1",
        poke_interval=60,
        timeout=3600,
        mode="poke",
    )
    
    get_load_id = PythonOperator(
        task_id="get_load_id",
        python_callable=get_load_id_callable,
    )
    
    workflow_registration = PythonOperator(
        task_id="workflow_registration",
        python_callable=workflow_registration_callable,
    )
    
    wait_for_success_end = ExternalTaskSensor(
        task_id="wait_for_success_end",
        external_dag_id="WF_MAIN_DATASETS_LOAD_L2_TO_L2",
        external_task_id="end",
        allowed_states=["success"],
        failed_states=["failed", "skipped"],
        execution_delta=timedelta(days=1),
        poke_interval=100,
        timeout=7200,
        mode="poke",
    )
    
    run_sys_kill_all_session_pg = TriggerDagRunOperator(
        task_id="run_sys_kill_all_session_pg",
        trigger_dag_id="sys_kill_all_session_pg",
        wait_for_completion=True,
        reset_dag_run=True,
    )
    
    run_wf_data_preparation_for_reports = TriggerDagRunOperator(
        task_id="run_wf_data_preparation_for_reports",
        trigger_dag_id="wf_data_preparation_for_reports",
        wait_for_completion=True,
        reset_dag_run=True,
        pool="dwh_l2",
        pool_slots=1,
    )
    
    load_ds_client_segmentation = TriggerDagRunOperator(
        task_id="load_ds_client_segmentation",
        trigger_dag_id="l1_to_l2_p_load_data_ds_client_segmentation_full",
        wait_for_completion=True,
        reset_dag_run=True,
    )
    
    send_flg_to_sap = PythonOperator(
        task_id="send_flg_to_sap",
        python_callable=send_flg_to_sap_callable,
    )
    
    end = PythonOperator(
        task_id="end",
        python_callable=end_callable,
    )
    
    email_on_failure = EmailOperator(
        task_id="email_on_failure",
        to="test@gmail.com",
        subject="Airflow DAG Execution Failure",
        html_content="""
        <h3>DAG Execution Failed</h3>
        <p>DAG: {{ dag.dag_id }}</p>
        <p>Execution Date: {{ ds }}</p>
        <p>Log URL: <a href="{{ ti.log_url }}">View Logs</a></p>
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