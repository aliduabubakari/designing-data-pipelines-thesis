import json
import time
from datetime import datetime, timedelta
from typing import Dict, Any

from airflow import DAG
from airflow.decorators import task
from airflow.exceptions import AirflowException
from airflow.models.baseoperator import BaseOperator
from airflow.operators.python import PythonOperator, BranchPythonOperator
from airflow.operators.dummy import DummyOperator
from airflow.sensors.python import PythonSensor
from airflow.utils.context import Context

try:
    from google.cloud import dataform_v1beta1
except ImportError:
    # For local development/testing without the actual library
    dataform_v1beta1 = None


default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 0,
    'retry_delay': timedelta(minutes=0),
}


with DAG(
    dag_id='data-transformation-pipeline',
    description='Data transformation pipeline using Google Cloud Dataform',
    schedule_interval=None,
    start_date=datetime(2023, 1, 1),
    catchup=False,
    default_args=default_args,
    tags=['dataform', 'gcp', 'data-transformation'],
) as dag:

    start = DummyOperator(task_id='start')

    @task(task_id='parse_input_params')
    def parse_input_params(**kwargs) -> Dict[str, Any]:
        """
        Parse input parameters and prepare compilation configuration.
        """
        ti = kwargs['ti']
        logical_date = kwargs['logical_date']
        
        # Get description_param from DAG run configuration
        description_param = kwargs['dag_run'].conf.get('description_param', 'default_description')
        
        # Prepare compilation configuration
        compilation_config = {
            'git_commitish': 'full-version',
            'logical_date': logical_date.isoformat(),
            'description_param': description_param,
            'variables': {
                'execution_date': logical_date.strftime('%Y-%m-%d'),
                'description': description_param,
            }
        }
        
        ti.xcom_push(key='compilation_result', value=compilation_config)
        return compilation_config

    @task(task_id='create_compilation_result')
    def create_compilation_result(**kwargs) -> str:
        """
        Create Dataform compilation result with dynamic parameters.
        """
        ti = kwargs['ti']
        compilation_config = ti.xcom_pull(task_ids='parse_input_params', key='compilation_result')
        
        if dataform_v1beta1 is None:
            # Mock implementation for testing
            import uuid
            compilation_result_name = f"projects/whejna-modelling-sandbox/locations/europe-west3/repositories/training-repo/compilationResults/mock-{uuid.uuid4()}"
            print(f"Mock compilation result created: {compilation_result_name}")
            print(f"Compilation config: {json.dumps(compilation_config, indent=2)}")
        else:
            # Real implementation using Google Cloud Dataform
            client = dataform_v1beta1.DataformClient()
            
            parent = f"projects/whejna-modelling-sandbox/locations/europe-west3/repositories/training-repo"
            
            compilation_request = dataform_v1beta1.CreateCompilationResultRequest(
                parent=parent,
                compilation_result=dataform_v1beta1.CompilationResult(
                    git_commitish=compilation_config['git_commitish'],
                    code_compilation_config=dataform_v1beta1.CompilationResult.CodeCompilationConfig(
                        vars=compilation_config['variables']
                    )
                )
            )
            
            response = client.create_compilation_result(request=compilation_request)
            compilation_result_name = response.name
        
        ti.xcom_push(key='compilation_result_name', value=compilation_result_name)
        return compilation_result_name

    @task(task_id='create_workflow_invocation')
    def create_workflow_invocation(**kwargs) -> str:
        """
        Create and trigger Dataform workflow invocation.
        """
        ti = kwargs['ti']
        compilation_result_name = ti.xcom_pull(task_ids='create_compilation_result', key='compilation_result_name')
        
        if dataform_v1beta1 is None:
            # Mock implementation for testing
            import uuid
            workflow_invocation_name = f"projects/whejna-modelling-sandbox/locations/europe-west3/repositories/training-repo/workflowInvocations/mock-{uuid.uuid4()}"
            print(f"Mock workflow invocation created: {workflow_invocation_name}")
            print(f"Using compilation result: {compilation_result_name}")
        else:
            # Real implementation using Google Cloud Dataform
            client = dataform_v1beta1.DataformClient()
            
            parent = f"projects/whejna-modelling-sandbox/locations/europe-west3/repositories/training-repo"
            
            workflow_invocation_request = dataform_v1beta1.CreateWorkflowInvocationRequest(
                parent=parent,
                workflow_invocation=dataform_v1beta1.WorkflowInvocation(
                    compilation_result=compilation_result_name,
                    invocation_config=dataform_v1beta1.WorkflowInvocation.InvocationConfig(
                        fully_refresh_incremental_tables_enabled=True
                    )
                )
            )
            
            response = client.create_workflow_invocation(request=workflow_invocation_request)
            workflow_invocation_name = response.name
        
        ti.xcom_push(key='workflow_invocation_name', value=workflow_invocation_name)
        return workflow_invocation_name

    class DataformWorkflowSensor(PythonSensor):
        """
        Custom sensor to monitor Dataform workflow invocation completion status.
        """
        def __init__(
            self,
            project_id: str,
            region: str,
            repository_id: str,
            expected_statuses: list,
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
            
            if dataform_v1beta1 is None:
                # Mock implementation for testing
                print(f"Mock checking workflow invocation: {workflow_invocation_name}")
                # Simulate completion after 2 seconds
                time.sleep(2)
                print("Mock workflow invocation completed successfully")
                return True
            else:
                # Real implementation using Google Cloud Dataform
                client = dataform_v1beta1.DataformClient()
                
                request = dataform_v1beta1.GetWorkflowInvocationRequest(
                    name=workflow_invocation_name
                )
                
                response = client.get_workflow_invocation(request=request)
                
                if response.state.name in self.expected_statuses:
                    if response.state.name == 'FAILED':
                        raise AirflowException(f"Dataform workflow invocation failed: {workflow_invocation_name}")
                    return True
                
                return False

    is_workflow_invocation_done = DataformWorkflowSensor(
        task_id='is_workflow_invocation_done',
        project_id='whejna-modelling-sandbox',
        region='europe-west3',
        repository_id='training-repo',
        expected_statuses=['SUCCEEDED', 'FAILED'],
        mode='reschedule',
        poke_interval=30,  # Check every 30 seconds
        timeout=3600,  # Timeout after 1 hour
    )

    end = DummyOperator(task_id='end')

    # Set up dependencies
    start >> parse_input_params() >> create_compilation_result() >> create_workflow_invocation() >> is_workflow_invocation_done >> end