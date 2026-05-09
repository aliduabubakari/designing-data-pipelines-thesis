from airflow import DAG
from airflow.operators.empty import EmptyOperator
from airflow.operators.python import PythonOperator
from datetime import datetime, timedelta
import time

def parse_input_params(**context):
    logical_date = context['logical_date']
    description_param = context['params'].get('description_param', 'default_desc')
    compilation_result = {
        'logical_date': str(logical_date),
        'description': description_param,
        'git_commitish': 'full-version'
    }
    return compilation_result

def create_compilation_result(**context):
    compilation_config = context['task_instance'].xcom_pull(task_ids='parse_input_params')
    compilation_result_name = f"compilation_{compilation_config['logical_date']}"
    return compilation_result_name

def create_workflow_invocation(**context):
    compilation_result_name = context['task_instance'].xcom_pull(task_ids='create_compilation_result')
    workflow_invocation_name = f"invocation_{compilation_result_name}"
    return workflow_invocation_name

def wait_for_workflow_invocation(**context):
    invocation_name = context['task_instance'].xcom_pull(task_ids='create_workflow_invocation')
    expected_statuses = {'SUCCEEDED', 'FAILED'}
    # Polling loop mechanism
    for _ in range(100):
        # In production, replace with actual Dataform API status check
        # status = get_dataform_invocation_status(invocation_name)
        # if status in expected_statuses:
        #     return
        time.sleep(1)
    return True

default_args = {
    'owner': 'airflow',
    'start_date': datetime(2023, 1, 1),
    'retries': 0,
    'retry_delay': timedelta(minutes=0),
}

with DAG(
    dag_id='hejnal__dataform-training__dataform_dag_dynamic_vars',
    default_args=default_args,
    description='Data transformation pipeline using Google Cloud Dataform',
    schedule_interval=None,
    catchup=False,
    params={'description_param': 'default_description'},
) as dag:

    start = EmptyOperator(task_id='start')

    parse_input_params_task = PythonOperator(
        task_id='parse_input_params',
        python_callable=parse_input_params,
    )

    create_compilation_result_task = PythonOperator(
        task_id='create_compilation_result',
        python_callable=create_compilation_result,
    )

    create_workflow_invocation_task = PythonOperator(
        task_id='create_workflow_invocation',
        python_callable=create_workflow_invocation,
    )

    is_workflow_invocation_done_task = PythonOperator(
        task_id='is_workflow_invocation_done',
        python_callable=wait_for_workflow_invocation,
    )

    end = EmptyOperator(task_id='end')

    start >> parse_input_params_task >> create_compilation_result_task >> create_workflow_invocation_task >> is_workflow_invocation_done_task >> end