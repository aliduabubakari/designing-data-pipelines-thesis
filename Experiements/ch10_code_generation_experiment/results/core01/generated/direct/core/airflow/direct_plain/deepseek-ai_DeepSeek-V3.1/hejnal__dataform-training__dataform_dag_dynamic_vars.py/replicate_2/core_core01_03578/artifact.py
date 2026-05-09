from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.empty import EmptyOperator
from airflow.providers.google.cloud.sensors.dataform import DataformWorkflowInvocationStateSensor
from airflow.providers.google.cloud.hooks.dataform import DataformHook
from airflow.utils.dates import days_ago
from datetime import datetime, timedelta
import json

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 0,
    'retry_delay': timedelta(minutes=0),
}

def parse_input_params(description_param, logical_date, **kwargs):
    compilation_config = {
        "git_commitish": "full-version",
        "code_compilation_config": {
            "vars": {
                "description_param": description_param,
                "logical_date": logical_date.isoformat() if logical_date else None
            }
        }
    }
    kwargs['ti'].xcom_push(key='compilation_result', value=json.dumps(compilation_config))

def create_compilation_result(project_id, region, repository_id, **kwargs):
    ti = kwargs['ti']
    compilation_config_str = ti.xcom_pull(key='compilation_result')
    compilation_config = json.loads(compilation_config_str)
    
    hook = DataformHook()
    compilation_result = hook.create_compilation_result(
        project_id=project_id,
        region=region,
        repository_id=repository_id,
        compilation_result=compilation_config
    )
    compilation_result_name = compilation_result.name
    ti.xcom_push(key='compilation_result_name', value=compilation_result_name)

def create_workflow_invocation(project_id, region, repository_id, **kwargs):
    ti = kwargs['ti']
    compilation_result_name = ti.xcom_pull(key='compilation_result_name')
    
    hook = DataformHook()
    workflow_invocation = hook.create_workflow_invocation(
        project_id=project_id,
        region=region,
        repository_id=repository_id,
        workflow_invocation={
            "compilation_result": compilation_result_name,
            "invocation_config": {
                "fully_refresh_incremental_tables_enabled": True
            }
        }
    )
    workflow_invocation_name = workflow_invocation.name
    ti.xcom_push(key='workflow_invocation_name', value=workflow_invocation_name)

with DAG(
    'data-transformation-pipeline',
    default_args=default_args,
    description='Data transformation pipeline using Google Cloud Dataform',
    schedule_interval=None,
    start_date=days_ago(1),
    catchup=False,
    tags=['dataform', 'transformation'],
) as dag:

    start = EmptyOperator(task_id='start')
    
    parse_input_params_task = PythonOperator(
        task_id='parse_input_params',
        python_callable=parse_input_params,
        op_kwargs={
            'description_param': '{{ dag_run.conf.get("description_param", "") }}',
            'logical_date': '{{ dag_run.logical_date }}'
        }
    )
    
    create_compilation_result_task = PythonOperator(
        task_id='create_compilation_result',
        python_callable=create_compilation_result,
        op_kwargs={
            'project_id': 'whejna-modelling-sandbox',
            'region': 'europe-west3',
            'repository_id': 'training-repo'
        }
    )
    
    create_workflow_invocation_task = PythonOperator(
        task_id='create_workflow_invocation',
        python_callable=create_workflow_invocation,
        op_kwargs={
            'project_id': 'whejna-modelling-sandbox',
            'region': 'europe-west3',
            'repository_id': 'training-repo'
        }
    )
    
    is_workflow_invocation_done_task = DataformWorkflowInvocationStateSensor(
        task_id='is_workflow_invocation_done',
        project_id='whejna-modelling-sandbox',
        region='europe-west3',
        repository_id='training-repo',
        workflow_invocation_id='{{ ti.xcom_pull(key="workflow_invocation_name").split("/")[-1] }}',
        expected_statuses=['SUCCEEDED', 'FAILED']
    )
    
    end = EmptyOperator(task_id='end')
    
    start >> parse_input_params_task >> create_compilation_result_task >> create_workflow_invocation_task >> is_workflow_invocation_done_task >> end