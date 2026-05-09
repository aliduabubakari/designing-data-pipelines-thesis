from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.empty import EmptyOperator
from airflow.sensors.base import BaseSensorOperator
from airflow.utils.context import Context
from google.cloud.dataform_v1beta1 import DataformClient
from google.cloud.dataform_v1beta1.types import CompilationResult, WorkflowInvocation
from datetime import datetime
import json
from typing import Any, Dict, List

default_args = {
    'owner': 'airflow',
    'start_date': datetime(2023, 1, 1),
    'retries': 0,
    'retry_delay': 0,
}

def parse_input_params(**kwargs) -> Dict[str, Any]:
    description_param = kwargs.get('params', {}).get('description_param')
    logical_date = kwargs['logical_date']
    
    compilation_config = {
        "git_commitish": "full-version",
        "params": {
            "description_param": description_param,
            "logical_date": logical_date.isoformat()
        }
    }
    
    kwargs['ti'].xcom_push(key='compilation_result', value=json.dumps(compilation_config))
    return compilation_config

def create_compilation_result(**kwargs) -> str:
    ti = kwargs['ti']
    compilation_config_str = ti.xcom_pull(task_ids='parse_input_params', key='compilation_result')
    compilation_config = json.loads(compilation_config_str)
    
    client = DataformClient()
    parent = f"projects/whejna-modelling-sandbox/locations/europe-west3/repositories/training-repo"
    
    compilation_result = CompilationResult(
        git_commitish=compilation_config["git_commitish"],
        code_compilation_config={
            "vars": compilation_config["params"]
        }
    )
    
    response = client.create_compilation_result(
        parent=parent,
        compilation_result=compilation_result
    )
    
    compilation_result_name = response.name
    ti.xcom_push(key='compilation_result_name', value=compilation_result_name)
    return compilation_result_name

def create_workflow_invocation(**kwargs) -> str:
    ti = kwargs['ti']
    compilation_result_name = ti.xcom_pull(task_ids='create_compilation_result', key='compilation_result_name')
    
    client = DataformClient()
    parent = f"projects/whejna-modelling-sandbox/locations/europe-west3/repositories/training-repo"
    
    workflow_invocation = WorkflowInvocation(
        compilation_result=compilation_result_name,
        fully_refresh_incremental_tables_enabled=True
    )
    
    response = client.create_workflow_invocation(
        parent=parent,
        workflow_invocation=workflow_invocation
    )
    
    workflow_invocation_name = response.name
    ti.xcom_push(key='workflow_invocation_name', value=workflow_invocation_name)
    return workflow_invocation_name

class DataformWorkflowInvocationSensor(BaseSensorOperator):
    def __init__(
        self,
        project_id: str,
        region: str,
        repository_id: str,
        expected_statuses: List[str],
        **kwargs
    ):
        super().__init__(**kwargs)
        self.project_id = project_id
        self.region = region
        self.repository_id = repository_id
        self.expected_statuses = expected_statuses

    def poke(self, context: Context) -> bool:
        ti = context['ti']
        workflow_invocation_name = ti.xcom_pull(task_ids='create_workflow_invocation', key='workflow_invocation_name')
        
        client = DataformClient()
        workflow_invocation = client.get_workflow_invocation(name=workflow_invocation_name)
        
        if workflow_invocation.state.name in self.expected_statuses:
            if workflow_invocation.state.name == "FAILED":
                raise ValueError(f"Workflow invocation failed: {workflow_invocation_name}")
            return True
        
        return False

with DAG(
    'data-transformation-pipeline',
    default_args=default_args,
    schedule_interval=None,
    catchup=False,
    tags=['dataform', 'transformation']
) as dag:

    start = EmptyOperator(task_id='start')
    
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
    
    is_workflow_invocation_done_task = DataformWorkflowInvocationSensor(
        task_id='is_workflow_invocation_done',
        project_id='whejna-modelling-sandbox',
        region='europe-west3',
        repository_id='training-repo',
        expected_statuses=['SUCCEEDED', 'FAILED'],
        mode='reschedule'
    )
    
    end = EmptyOperator(task_id='end')
    
    start >> parse_input_params_task >> create_compilation_result_task >> create_workflow_invocation_task >> is_workflow_invocation_done_task >> end