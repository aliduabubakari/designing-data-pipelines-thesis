from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.email import EmailOperator
from airflow.sensors.sql_sensor import SqlSensor
from airflow.sensors.external_task import ExternalTaskSensor
from airflow.operators.trigger_dagrun import TriggerDagRunOperator
from airflow.utils.trigger_rule import TriggerRule


def get_load_id_callable(**context):
    # Placeholder: generate or retrieve a load ID
    load_id = "LOAD_ID_" + context["ts_nodash"]
    context["ti"].xcom_push(key="load_id", value=load_id)


def workflow_registration_callable(**context):
    load_id = context["ti"].xcom_pull(key="load_id", task_ids="get_load_id")
    # Placeholder: register workflow with load_id
    print(f"Registering workflow with load_id: {load_id}")


def end_callable(**context):
    load_id = context["ti"].xcom_pull(key="load_id", task_ids="get_load_id")
    # Placeholder: finalize workflow with success status
    print(f"Finalizing workflow with load_id: {load_id}")


def send_flg_to_sap_callable(**context):
    # Placeholder: send flag to SAP using data from wk_export.ds_client_segmentation_last_v
    print("Sending flag to SAP system")


default_args = {
    "owner": "airflow",
    "depends_on_past": False,
    "email_on_failure": False,
    "email_on_retry": False,
    "retries": 0,
    "retry_delay": timedelta(minutes=5),
}

with DAG(
    dag_id="WF_MAIN_DATASETS_LOAD_L2_TO_L2",
    default_args=default_args,
    description="Main workflow for loading datasets from DWH L2 to L2 with segmentation processing and SAP integration",
    schedule_interval=None,
    start_date=datetime(2024, 12, 22),
    catchup=False,
    tags=["data_warehouse"],
) as dag:

    wait_for_l2_full_load = SqlSensor(
        task_id="wait_for_l2_full_load",
        conn_id="dwh",
        sql="select * from md.dwh_flag where flag_cd = 'l1_to_l2_load_successfull' and bussines_date = current_date - 1",
        poke_interval=60,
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
        execution_delta=timedelta(days=1),
        poke_interval=100,
        timeout=3600,
    )

    run_sys_kill_all_session_pg = TriggerDagRunOperator(
        task_id="run_sys_kill_all_session_pg",
        trigger_dag_id="sys_kill_all_session_pg",
        wait_for_completion=True,
        retries=0,
    )

    run_wf_data_preparation_for_reports = TriggerDagRunOperator(
        task_id="run_wf_data_preparation_for_reports",
        trigger_dag_id="wf_data_preparation_for_reports",
        wait_for_completion=True,
        pool="dwh_l2",
        pool_slots=1,
        retries=0,
    )

    load_ds_client_segmentation = TriggerDagRunOperator(
        task_id="load_ds_client_segmentation",
        trigger_dag_id="l1_to_l2_p_load_data_ds_client_segmentation_full",
        wait_for_completion=True,
        retries=0,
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
        to=["test@gmail.com"],
        subject="Airflow DAG Execution Failure",
        html_content="DAG {{ dag.dag_id }} failed on {{ ds }}.",
        trigger_rule=TriggerRule.ONE_FAILED,
    )

    # Dependencies
    wait_for_l2_full_load >> get_load_id >> workflow_registration >> wait_for_success_end >> run_sys_kill_all_session_pg

    run_sys_kill_all_session_pg >> [run_wf_data_preparation_for_reports, load_ds_client_segmentation]

    run_wf_data_preparation_for_reports >> end
    load_ds_client_segmentation >> send_flg_to_sap >> end

    end >> email_on_failure