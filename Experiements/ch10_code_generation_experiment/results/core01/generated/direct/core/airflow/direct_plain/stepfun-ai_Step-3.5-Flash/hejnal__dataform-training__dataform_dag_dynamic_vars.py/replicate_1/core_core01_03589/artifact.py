from airflow import DAG
from airflow.operators.dummy import DummyOperator
from airflow.operators.python import PythonOperator
from airflow.sensors.base import BaseSensorOperator
from airflow.utils.dates import days_ago
from airflow.utils.trigger_rule import TriggerRule
from google.cloud import dataform_v1beta1
from google.api_core.exceptions import NotFound
from typing import Any, Dict
import time


def parse_input_params(**context: Dict[str, Any]) -> Dict[str, Any]:
    """Parse input parameters and prepare compilation configuration."""
    dag_run = context.get('dag_run')
    description_param = dag_run.conf.get('description_param') if dag_run and dag_run.conf else None
    logical_date = context.get('logical_date')
    
    if description_param is None:
        raise ValueError("Missing required parameter: description_param")
    
    git_commitish = 'full-version'
    
    compilation_result = {
        'description_param': description_param,
        'logical_date': logical_date.isoformat() if logical_date else None,
        'git_commitish': git_commitish
    }
    
    return compilation_result


def create_compilation_result(**context: Dict[str, Any]) -> str:
    """Create Dataform compilation result with dynamic parameters."""
    ti = context['ti']
    compilation_result = ti.xcom_pull(task_ids='parse_input_params')
    
    project_id = 'whejna-modelling-sandbox'
    region = 'europe-west3'
    repository_id = 'training-repo'
    
    client = dataform_v1beta1.DataformClient()
    parent = f"projects/{project_id}/locations/{region}/repositories/{repository_id}"
    
    compilation_config = dataform_v1beta1.CompilationConfig(
        git_commitish=compilation_result['git_commitish'],
        description=compilation_result['description_param']
    )
    
    compilation_result_obj = dataform_v1beta1.CompilationResult(
        compilation_config=compilation_config
    )
    
    response = client.create_compilation_result(
        parent=parent,
        compilation_result=compilation_result_obj
    )
    
    return response.name


def create_workflow_invocation(**context: Dict[str, Any]) -> str:
    """Create and trigger Dataform workflow invocation."""
    ti = context['ti']
    compilation_result_name = ti.xcom_pull(task_ids='create_compilation_result')
    
    project_id = 'whejna-modelling-sandbox'
    region = 'europe-west3'
    repository_id = 'training-repo'
    
    client = dataform_v1beta1.DataformClient()
    parent = f"projects/{project_id}/locations/{region}/repositories/{repository_id}"
    
    invocation_config = dataform_v1beta1.InvocationConfig(
        fully_refresh_incremental_tables_enabled=True
    )
    
    workflow_invocation = dataform_v1beta1.WorkflowInvocation(
        compilation_result=compilation_result_name,
        invocation_config=invocation_config
    )
    
    response = client.create_workflow_invocation(
        parent=parent,
        workflow_invocation=workflow_invocation,
        async_=False
    )
    
    return response.name


class DataformWorkflowInvocationSensor(BaseSensorOperator):
    """Sensor to monitor Dataform workflow invocation completion status."""
    
    template_fields = ('workflow_invocation_name', 'project_id', 'region', 'repository_id', 'expected_statuses')
    
    def __init__(
        self,
        workflow_invocation_name: str,
        project_id: str,
        region: str,
        repository_id: str,
        expected_statuses: str = "SUCCEEDED, FAILED",
        **kwargs: Any
    ) -> None:
        super().__init__(**kwargs)
        self.workflow_invocation_name = workflow_invocation_name
        self.project_id = project_id
        self.region = region
        self.repository_id = repository_id
        self.expected_statuses = [s.strip() for s in expected_statuses.split(',')]
        self.client = dataform_v1beta1.DataformClient()
    
    def poke(self, context: Dict[str, Any]) -> bool:
        """Check if workflow invocation has reached an expected status."""
        try:
            workflow_invocation = self.client.get_workflow_invocation(
                name=self.workflow_invocation_name
            )
            current_state = workflow_invocation.state.name
            
            if current_state in self.expected_statuses:
                if current_state == 'FAILED':
                    raise ValueError(f"Workflow invocation {self.workflow_invocation_name} failed with state: {current_state}")
                return True
            
            self.log.info(f"Workflow invocation {self.workflow_invocation_name} current state: {current_state}")
            return False
            
        except NotFound:
            self.log.warning(f"Workflow invocation {self.workflow_invocation_name} not found yet")
            return False


def is_workflow_invocation_done(**context: Dict[str, Any]) -> str:
    """Monitor Dataform workflow invocation completion status."""
    ti = context['ti']
    workflow_invocation_name = ti.xcom_pull(task_ids='create_workflow_invocation')
    
    return workflow_invocation_name


default_args = {
    'retries': 0,
    'retry_delay': None,
}

with DAG(
    'hejnal__dataform-training__dataform_dag_dynamic_vars',
    default_args=default_args,
    description='Data transformation pipeline using Google Cloud Dataform',
    schedule_interval=None,
    catchup=False,
    start_date=days_ago(1),
    tags=['dataform', 'training'],
    max_active_runs=1
) as dag:
    
    start = DummyOperator(
        task_id='start',
    )
    
    parse_input_params_task = PythonOperator(
        task_id='parse_input_params',
        python_callable=parse_input_params,
        provide_context=True,
    )
    
    create_compilation_result_task = PythonOperator(
        task_id='create_compilation_result',
        python_callable=create_compilation_result,
        provide_context=True,
    )
    
    create_workflow_invocation_task = PythonOperator(
        task_id='create_workflow_invocation',
        python_callable=create_workflow_invocation,
        provide_context=True,
    )
    
    is_workflow_invocation_done_task = PythonOperator(
        task_id='is_workflow_invocation_done',
        python_callable=is_workflow_invocation_done,
        provide_context=True,
    )
    
    wait_for_workflow = DataformWorkflowInvocationSensor(
        task_id='wait_for_workflow',
        workflow_invocation_name="{{ ti.xcom_pull(task_ids='is_workflow_invocation_done') }}",
        project_id='whejna-modelling-sandbox',
        region='europe-west3',
        repository_id='training-repo',
        expected_statuses='SUCCEEDED, FAILED',
        poke_interval=30,
        timeout=60 * 60,
        mode='reschedule',
    )
    
    end = DummyOperator(
        task_id='end',
        trigger_rule=TriggerRule.ALL_DONE,
    )
    
    start >> parse_input_params_task >> create_compilation_result_task >> create_workflow_invocation_task >> is_workflow_invocation_done_task >> wait_for_workflow >> end