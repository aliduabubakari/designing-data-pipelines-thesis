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
    'start_date': days_ago(1),
    'retries': 0,
    'retry_delay': timedelta(minutes=0),
}

def parse_input_params(**kwargs):
    description_param = kwargs.get('params', {}).get('description_param')
    logical_date = kwargs['logical_date']
    
    compilation_config = {
        'git_commitish': 'full-version',
        'code_compilation_config': {
            'vars': {
                'description_param': description_param,
                'logical_date': logical_date.isoformat()
            }
        }
    }
    
    kwargs['ti'].xcom_push(key='compilation_result', value=compilation_config)

def create_compilation_result(**kwargs):
    ti = kwargs['ti']
    compilation_config = ti.xcom_pull(key='compilation_result')
    
    hook = DataformHook()
    compilation_result = hook.create_compilation_result(
        project_id='whejna-modelling-sandbox',
        region='europe-west3',
        repository_id='training-repo',
        compilation_result=compilation_config
    )
    
    compilation_result_name = compilation_result['name']
    ti.xcom_push(key='compilation_result_name', value=compilation_result_name)

def create_workflow_invocation(**kwargs):
    ti = kwargs['ti']
    compilation_result_name = ti.xcom_pull(key='compilation_result_name')
    
    hook = DataformHook()
    workflow_invocation = hook.create_workflow_invocation(
        project_id='whejna-modelling-sandbox',
        region='europe-west3',
        repository_id='training-repo',
        workflow_invocation={
            'compilation_result': compilation_result_name,
            'invocation_config': {
                'fully_refresh_incremental_tables_enabled': True
            }
        }
    )
    
    workflow_invocation_name = workflow_invocation['name']
    ti.xcom_push(key='workflow_invocation_name', value=workflow_invocation_name)

with DAG(
    'data-transformation-pipeline',
    default_args=default_args,
    schedule_interval=None,
    catchup=False,
    tags=['dataform', 'transformation']
) as dag:
    
    start = EmptyOperator(task_id='start')
    
    end = EmptyOperator(task_id='end')
    
    parse_input_params_task = PythonOperator(
        task_id='parse_input_params',
        python_callable=parse_input_params,
        provide_context=True
    )
    
    create_compilation_result_task = PythonOperator(
        task_id='create_compilation_result',
        python_callable=create_compilation_result,
        provide_context=True
    )
    
    create_workflow_invocation_task = PythonOperator(
        task_id='create_workflow_invocation',
        python_callable=create_workflow_invocation,
        provide_context=True
    )
    
    is_workflow_invocation_done_task = DataformWorkflowInvocationStateSensor(
        task_id='is_workflow_invocation_done',
        project_id='whejna-modelling-sandbox',
        region='europe-west3',
        repository_id='training-repo',
        workflow_invocation_id='{{ ti.xcom_pull(key="workflow_invocation_name").split("/")[-1] }}',
        expected_statuses={'SUCCEEDED', 'FAILED'}
    )
    
    start >> parse_input_params_task >> create_compilation_result_task >> create_workflow_invocation_task >> is_workflow_invocation_done_task >> end