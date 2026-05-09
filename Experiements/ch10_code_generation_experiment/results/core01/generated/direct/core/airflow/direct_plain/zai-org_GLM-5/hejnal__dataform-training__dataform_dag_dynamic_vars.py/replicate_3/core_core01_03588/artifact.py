"""
Data transformation pipeline using Google Cloud Dataform.

This DAG processes data using Google Cloud Dataform with dynamic parameter injection,
including parameter parsing, compilation, workflow invocation, and state monitoring.
"""

from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.empty import EmptyOperator
from airflow.operators.python import PythonOperator
from airflow.sensors.python import PythonSensor

# Configuration constants
PROJECT_ID = 'whejna-modelling-sandbox'
REGION = 'europe-west3'
REPOSITORY_ID = 'training-repo'

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 0,
    'retry_delay': timedelta(minutes=0),
}


def get_dataform_client():
    """Get Dataform client instance."""
    from google.cloud.dataform_v1beta1 import DataformClient
    return DataformClient()


def parse_input_params(**context):
    """
    Parse input parameters and prepare compilation configuration.

    Extracts parameters from DAG run configuration and prepares
    the compilation result configuration for Dataform.
    """
    logical_date = context.get('logical_date')
    dag_run = context.get('dag_run')

    description_param = 'default'
    if dag_run and dag_run.conf:
        description_param = dag_run.conf.get('description_param', 'default')

    compilation_result = {
        'git_commitish': 'full-version',
        'logical_date': logical_date.isoformat() if logical_date else None,
        'description_param': description_param,
    }

    context['ti'].xcom_push(key='compilation_result', value=compilation_result)
    return compilation_result


def create_compilation_result(**context):
    """
    Create Dataform compilation result with dynamic parameters.

    Creates a compilation result in the Dataform repository
    using the parsed input parameters.
    """
    from google.cloud.dataform_v1beta1.types import CompilationResult

    ti = context['ti']
    compilation_result_config = ti.xcom_pull(
        task_ids='parse_input_params',
        key='compilation_result'
    )

    client = get_dataform_client()
    parent = f'projects/{PROJECT_ID}/locations/{REGION}/repositories/{REPOSITORY_ID}'

    compilation_result = CompilationResult(
        git_commitish=compilation_result_config.get('git_commitish', 'full-version'),
    )

    response = client.create_compilation_result(
        parent=parent,
        compilation_result=compilation_result,
    )

    ti.xcom_push(key='compilation_result_name', value=response.name)
    return response.name


def create_workflow_invocation(**context):
    """
    Create and trigger Dataform workflow invocation.

    Creates a workflow invocation from the compilation result
    and triggers the Dataform workflow execution.
    """
    from google.cloud.dataform_v1beta1.types import WorkflowInvocation

    ti = context['ti']
    compilation_result_name = ti.xcom_pull(
        task_ids='create_compilation_result',
        key='compilation_result_name'
    )

    client = get_dataform_client()
    parent = f'projects/{PROJECT_ID}/locations/{REGION}/repositories/{REPOSITORY_ID}'

    workflow_invocation = WorkflowInvocation(
        compilation_result=compilation_result_name,
        fully_refresh_incremental_tables_enabled=True,
    )

    response = client.create_workflow_invocation(
        parent=parent,
        workflow_invocation=workflow_invocation,
    )

    ti.xcom_push(key='workflow_invocation_name', value=response.name)
    return response.name


def check_workflow_invocation_state(**context):
    """
    Check if workflow invocation is complete.

    Polls the workflow invocation state and returns True when
    the workflow reaches a terminal state (SUCCEEDED or FAILED).
    """
    ti = context['ti']
    workflow_invocation_name = ti.xcom_pull(
        task_ids='create_workflow_invocation',
        key='workflow_invocation_name'
    )

    client = get_dataform_client()
    response = client.get_workflow_invocation(name=workflow_invocation_name)

    state = response.state
    state_name = state.name if hasattr(state, 'name') else str(state)

    expected_terminal_states = ['SUCCEEDED', 'FAILED']

    if state_name in expected_terminal_states:
        if state_name == 'SUCCEEDED':
            return True
        else:
            raise Exception(f'Workflow invocation failed with state: {state_name}')

    return False


with DAG(
    dag_id='data-transformation-pipeline',
    default_args=default_args,
    description='Data transformation pipeline using Google Cloud Dataform for data processing with parameter parsing, compilation, workflow invocation, and state monitoring',
    schedule_interval=None,
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=['dataform', 'data-transformation'],
) as dag:

    # Pipeline start marker
    start = EmptyOperator(task_id='start')

    # Parse input parameters and prepare compilation configuration
    parse_input_params_task = PythonOperator(
        task_id='parse_input_params',
        python_callable=parse_input_params,
    )

    # Create Dataform compilation result with dynamic parameters
    create_compilation_result_task = PythonOperator(
        task_id='create_compilation_result',
        python_callable=create_compilation_result,
    )

    # Create and trigger Dataform workflow invocation
    create_workflow_invocation_task = PythonOperator(
        task_id='create_workflow_invocation',
        python_callable=create_workflow_invocation,
    )

    # Monitor Dataform workflow invocation completion status
    is_workflow_invocation_done_task = PythonSensor(
        task_id='is_workflow_invocation_done',
        python_callable=check_workflow_invocation_state,
        poke_interval=30,
        timeout=3600,
        mode='poke',
    )

    # Pipeline completion marker
    end = EmptyOperator(task_id='end')

    # Define task dependencies
    start >> parse_input_params_task >> create_compilation_result_task >> create_workflow_invocation_task >> is_workflow_invocation_done_task >> end