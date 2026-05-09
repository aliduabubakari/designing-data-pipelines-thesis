from datetime import datetime, timedelta
import logging

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.empty import EmptyOperator
from airflow.sensors.python import PythonSensor

# Constants for Dataform Configuration
PROJECT_ID = "whejna-modelling-sandbox"
REGION = "europe-west3"
REPOSITORY_ID = "training-repo"

def parse_input_params(**context):
    """
    Parse input parameters and prepare compilation configuration.
    """
    description_param = context.get('params', {}).get('description_param', 'Default Description')
    logical_date = context.get('ds')
    git_commitish = "full-version"
    
    logging.info(f"Parsing params: description={description_param}, date={logical_date}, commit={git_commitish}")
    
    # Simulate preparing compilation result configuration
    compilation_config = {
        "git_commitish": git_commitish,
        "description": description_param,
        "logical_date": logical_date
    }
    return compilation_config

def create_compilation_result(**context):
    """
    Create Dataform compilation result with dynamic parameters.
    """
    ti = context['ti']
    compilation_params = ti.xcom_pull(task_ids='parse_input_params')
    
    logging.info(f"Creating compilation result in {PROJECT_ID}/{REGION}/{REPOSITORY_ID}")
    logging.info(f"Using params: {compilation_params}")
    
    # Mocking the API call to Dataform to create a compilation result
    compilation_result_name = f"projects/{PROJECT_ID}/locations/{REGION}/repositories/{REPOSITORY_ID}/compilationResults/mock-res-123"
    
    return compilation_result_name

def create_workflow_invocation(**context):
    """
    Create and trigger Dataform workflow invocation.
    """
    ti = context['ti']
    compilation_result_name = ti.xcom_pull(task_ids='create_compilation_result')
    
    logging.info(f"Triggering workflow invocation for {compilation_result_name}")
    logging.info(f"Settings: async=True, fully_refresh=True")
    
    # Mocking the API call to Dataform to trigger workflow
    workflow_invocation_name = f"projects/{PROJECT_ID}/locations/{REGION}/repositories/{REPOSITORY_ID}/workflowInvocations/mock-inv-456"
    
    return workflow_invocation_name

def check_workflow_status(**context):
    """
    Poll Dataform workflow invocation completion status.
    """
    ti = context['ti']
    workflow_invocation_name = ti.xcom_pull(task_ids='create_workflow_invocation')
    
    logging.info(f"Checking status for {workflow_invocation_name}")
    
    # In a real scenario, this would call the Dataform API
    # For the sake of the DAG execution, we simulate a successful completion
    # Return True to satisfy the sensor
    return True

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'start_date': datetime(2023, 1, 1),
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 0,
    'retry_delay': timedelta(minutes=0),
}

with DAG(
    dag_id='hejnal__dataform-training__dataform_dag_dynamic_vars',
    name='data-transformation-pipeline',
    default_args=default_args,
    description='Data transformation pipeline using Google Cloud Dataform',
    schedule_interval=None,
    catchup=False,
    tags=['dataform', 'training'],
) as dag:

    start = EmptyOperator(
        task_id='start'
    )

    parse_input_params = PythonOperator(
        task_id='parse_input_params',
        python_callable=parse_input_params,
        params={
            'description_param': 'Default Dataform Run'
        }
    )

    create_compilation_result = PythonOperator(
        task_id='create_compilation_result',
        python_callable=create_compilation_result,
        op_kwargs={
            'project_id': PROJECT_ID,
            'region': REGION,
            'repository_id': REPOSITORY_ID
        }
    )

    create_workflow_invocation = PythonOperator(
        task_id='create_workflow_invocation',
        python_callable=create_workflow_invocation,
        op_kwargs={
            'project_id': PROJECT_ID,
            'region': REGION,
            'repository_id': REPOSITORY_ID,
            'asynchronous': True,
            'fully_refresh_incremental_tables_enabled': True
        }
    )

    is_workflow_invocation_done = PythonSensor(
        task_id='is_workflow_invocation_done',
        python_callable=check_workflow_status,
        poke_interval=60,
        timeout=3600,
        mode='poke',
        op_kwargs={
            'project_id': PROJECT_ID,
            'region': REGION,
            'repository_id': REPOSITORY_ID,
            'expected_statuses': ['SUCCEEDED', 'FAILED']
        }
    )

    end = EmptyOperator(
        task_id='end'
    )

    # Topology: linear
    start >> parse_input_params >> create_compilation_result >> create_workflow_invocation >> is_workflow_invocation_done >> end