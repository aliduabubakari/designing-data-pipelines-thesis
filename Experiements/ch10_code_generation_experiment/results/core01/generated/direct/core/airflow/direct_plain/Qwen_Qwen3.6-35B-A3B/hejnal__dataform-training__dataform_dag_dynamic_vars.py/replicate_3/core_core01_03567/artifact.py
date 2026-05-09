import time
import logging
import requests
from datetime import datetime
from airflow import DAG
from airflow.operators.empty import EmptyOperator
from airflow.operators.python import PythonOperator
from airflow.utils.dates import days_ago
from google.auth import default
from google.auth.transport.requests import Request

logger = logging.getLogger(__name__)


def _get_auth_header():
    credentials, _ = default()
    credentials.refresh(Request())
    return {"Authorization": f"Bearer {credentials.token}"}


def parse_input_params(**kwargs):
    ti = kwargs['ti']
    params = kwargs.get('params', {})
    description_param = params.get('description_param', 'default_description')
    logical_date = params.get('logical_date', datetime.utcnow().isoformat())

    compilation_result = {
        'description': description_param,
        'logical_date': logical_date,
        'git_commitish': 'full-version'
    }
    ti.xcom_push(key='compilation_result', value=compilation_result)
    logger.info(f"Parsed compilation result: {compilation_result}")
    return compilation_result


def create_compilation_result(**kwargs):
    ti = kwargs['ti']
    compilation_config = ti.xcom_pull(task_ids='parse_input_params', key='compilation_result')
    project_id = 'whejna-modelling-sandbox'
    region = 'europe-west3'
    repo_id = 'training-repo'

    url = f"https://{region}-dataform.googleapis.com/v1beta1/projects/{project_id}/locations/{region}/repositories/{repo_id}:compile"
    headers = _get_auth_header()
    payload = {"git_commitish": "full-version"}

    response = requests.post(url, headers=headers, json=payload)
    response.raise_for_status()
    compilation_result_name = response.json().get('name')
    ti.xcom_push(key='compilation_result_name', value=compilation_result_name)
    logger.info(f"Created compilation result: {compilation_result_name}")
    return compilation_result_name


def create_workflow_invocation(**kwargs):
    ti = kwargs['ti']
    compilation_result_name = ti.xcom_pull(task_ids='create_compilation_result', key='compilation_result_name')
    project_id = 'whejna-modelling-sandbox'
    region = 'europe-west3'
    repo_id = 'training-repo'

    url = f"https://{region}-dataform.googleapis.com/v1beta1/projects/{project_id}/locations/{region}/repositories/{repo_id}/workflowInvocations"
    headers = _get_auth_header()
    params = {
        "asynchronous": "true",
        "fully_refresh_incremental_tables_enabled": "true"
    }
    payload = {"compilationResult": compilation_result_name}

    response = requests.post(url, headers=headers, params=params, json=payload)
    response.raise_for_status()
    invocation_name = response.json().get('name')
    ti.xcom_push(key='workflow_invocation_name', value=invocation_name)
    logger.info(f"Created workflow invocation: {invocation_name}")
    return invocation_name


def is_workflow_invocation_done(**kwargs):
    ti = kwargs['ti']
    invocation_name = ti.xcom_pull(task_ids='create_workflow_invocation', key='workflow_invocation_name')
    project_id = 'whejna-modelling-sandbox'
    region = 'europe-west3'
    repo_id = 'training-repo'

    url = f"https://{region}-dataform.googleapis.com/v1beta1/{invocation_name}"
    headers = _get_auth_header()
    expected_statuses = {'SUCCEEDED', 'FAILED'}

    while True:
        response = requests.get(url, headers=headers)
        response.raise_for_status()
        status = response.json().get('state')
        if status in expected_statuses:
            if status == 'FAILED':
                raise Exception(f"Workflow invocation failed with status: {status}")
            logger.info(f"Workflow invocation completed with status: {status}")
            break
        logger.info(f"Workflow invocation still running with status: {status}. Polling again in 30s...")
        time.sleep(30)

    return status


with DAG(
    dag_id='hejnal__dataform-training__dataform_dag_dynamic_vars',
    schedule_interval=None,
    catchup=False,
    default_args={
        'owner': 'airflow',
        'retries': 0,
        'retry_delay': 0,
        'start_date': days_ago(1),
    },
    params={
        'description_param': 'default_description',
        'logical_date': '{{ ds }}'
    },
    description='Data transformation pipeline using Google Cloud Dataform',
    tags=['dataform', 'transformation'],
) as dag:

    start = EmptyOperator(task_id='start')
    parse_input_params = PythonOperator(
        task_id='parse_input_params',
        python_callable=parse_input_params,
    )
    create_compilation_result = PythonOperator(
        task_id='create_compilation_result',
        python_callable=create_compilation_result,
    )
    create_workflow_invocation = PythonOperator(
        task_id='create_workflow_invocation',
        python_callable=create_workflow_invocation,
    )
    is_workflow_invocation_done = PythonOperator(
        task_id='is_workflow_invocation_done',
        python_callable=is_workflow_invocation_done,
    )
    end = EmptyOperator(task_id='end')

    start >> parse_input_params >> create_compilation_result >> create_workflow_invocation >> is_workflow_invocation_done >> end