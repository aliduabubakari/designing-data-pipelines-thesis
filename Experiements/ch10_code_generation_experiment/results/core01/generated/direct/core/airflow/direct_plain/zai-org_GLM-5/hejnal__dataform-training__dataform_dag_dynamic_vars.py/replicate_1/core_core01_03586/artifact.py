"""
Data transformation pipeline using Google Cloud Dataform.
Pipeline ID: hejnal__dataform-training__dataform_dag_dynamic_vars.py
"""

from datetime import datetime, timedelta
import time

from airflow import DAG
from airflow.operators.empty import EmptyOperator
from airflow.operators.python import PythonOperator
from airflow.providers.google.cloud.hooks.dataform import DataformHook


# Configuration constants
PROJECT_ID = 'whejna-modelling-sandbox'
REGION = 'europe-west3'
REPOSITORY_ID = 'training-repo'
GCP_CONN_ID = 'google_cloud_default'

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'retries': 0,
    'retry_delay': timedelta(minutes=0),
}


def parse_input_params(**context):
    """
    Parse input parameters and prepare compilation configuration.

    Returns compilation configuration with git_commitish and other parameters.
    """
    logical_date = context.get('logical_date')
    params = context.get('params', {})
    description_param = params.get('description_param', '')

    compilation_config = {
        'git_commitish': 'full-version',
        'logical_date': logical_date.isoformat() if logical_date else None,
        'description_param': description_param,
    }

    return compilation_config


def create_compilation_result(**context):
    """
    Create Dataform compilation result with dynamic parameters.

    Returns the compilation result name for use in workflow invocation.
    """
    ti = context['ti']
    config = ti.xcom_pull(task_ids='parse_input_params')

    hook = DataformHook(gcp_conn_id=GCP_CONN_ID)

    parent = f'projects/{PROJECT_ID}/locations/{REGION}/repositories/{REPOSITORY_ID}'

    compilation_result = {
        'git_commitish': config.get('git_commitish', 'main'),
    }

    result = hook.create_compilation_result(
        parent=parent,
        compilation_result=compilation_result,
    )

    return result.name


def create_workflow_invocation(**context):
    """
    Create and trigger Dataform workflow invocation.

    Returns the workflow invocation name for monitoring.
    """
    ti = context['ti']
    compilation_result_name = ti.xcom_pull(task_ids='create_compilation_result')

    hook = DataformHook(gcp_conn_id=GCP_CONN_ID)

    parent = f'projects/{PROJECT_ID}/locations/{REGION}/repositories/{REPOSITORY_ID}'

    workflow_invocation = {
        'compilation_result': compilation_result_name,
        'invocation_config': {
            'fully_refresh_incremental_tables_enabled': True,
        },
    }

    result = hook.create_workflow_invocation(
        parent=parent,
        workflow_invocation=workflow_invocation,
    )

    return result.name


def is_workflow_invocation_done(**context):
    """
    Monitor Dataform workflow invocation completion status.

    Polls until the workflow invocation reaches a terminal state.
    Raises exception if the workflow fails or is cancelled.
    """
    ti = context['ti']
    workflow_invocation_name = ti.xcom_pull(task_ids='create_workflow_invocation')

    hook = DataformHook(gcp_conn_id=GCP_CONN_ID)

    expected_states = ['SUCCEEDED', 'FAILED']
    poll_interval = 30  # seconds

    while True:
        invocation = hook.get_workflow_invocation(name=workflow_invocation_name)
        state = invocation.state

        # Convert enum to string if necessary
        state_str = state.name if hasattr(state, 'name') else str(state)

        if state_str in expected_states:
            if state_str == 'FAILED':
                raise Exception(f'Workflow invocation failed with state: {state_str}')
            return state_str

        # Handle unexpected terminal states
        if state_str in ['CANCELLED', 'STATE_UNSPECIFIED']:
            raise Exception(f'Workflow invocation ended with unexpected state: {state_str}')

        time.sleep(poll_interval)


with DAG(
    dag_id='data-transformation-pipeline',
    default_args=default_args,
    schedule_interval=None,
    catchup=False,
    start_date=datetime(2024, 1, 1),
    description='Data transformation pipeline using Google Cloud Dataform',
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
        python_callable=is_workflow_invocation_done,
    )

    end = EmptyOperator(task_id='end')

    # Define task dependencies (linear topology)
    start >> parse_input_params_task >> create_compilation_result_task >> create_workflow_invocation_task >> is_workflow_invocation_done_task >> end