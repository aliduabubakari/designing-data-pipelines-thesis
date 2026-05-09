import json
import logging
from datetime import datetime
from typing import Dict, Any

from airflow import DAG
from airflow.decorators import task
from airflow.operators.python import PythonOperator
from airflow.operators.empty import EmptyOperator
from airflow.sensors.python import PythonSensor
from airflow.exceptions import AirflowException

# Google Cloud Dataform imports
try:
    from google.cloud import dataform_v1beta1
    from google.api_core.exceptions import GoogleAPICallError
    DATAFORM_AVAILABLE = True
except ImportError:
    DATAFORM_AVAILABLE = False
    logging.warning("google-cloud-dataform package not installed. Install with: pip install google-cloud-dataform")

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 0,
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

    start = EmptyOperator(task_id='start')

    @task(task_id='parse_input_params')
    def parse_input_params(description_param: str = None, logical_date: str = None, **kwargs) -> Dict[str, Any]:
        """
        Parse input parameters and prepare compilation configuration.
        
        Args:
            description_param: Optional description parameter
            logical_date: Logical execution date from Airflow context
            
        Returns:
            Dictionary with compilation configuration
        """
        execution_date = kwargs.get('execution_date')
        if logical_date:
            execution_date = logical_date
        
        compilation_config = {
            'git_commitish': 'full-version',
            'code_compilation_config': {
                'default_database': 'bigquery',
                'default_schema': 'dataform',
                'assertion_schema': 'dataform_assertions',
                'vars': {}
            }
        }
        
        if description_param:
            compilation_config['code_compilation_config']['vars']['description_param'] = description_param
        
        if execution_date:
            compilation_config['code_compilation_config']['vars']['execution_date'] = str(execution_date)
        
        return compilation_config

    @task(task_id='create_compilation_result')
    def create_compilation_result(compilation_result: Dict[str, Any]) -> str:
        """
        Create Dataform compilation result with dynamic parameters.
        
        Args:
            compilation_result: Compilation configuration from previous step
            
        Returns:
            Compilation result name
        """
        if not DATAFORM_AVAILABLE:
            raise AirflowException("google-cloud-dataform package is not installed")
        
        project_id = 'whejna-modelling-sandbox'
        region = 'europe-west3'
        repository_id = 'training-repo'
        
        client = dataform_v1beta1.DataformClient()
        
        parent = client.repository_path(
            project=project_id,
            location=region,
            repository=repository_id
        )
        
        request = dataform_v1beta1.CreateCompilationResultRequest(
            parent=parent,
            compilation_result=dataform_v1beta1.CompilationResult(
                git_commitish=compilation_result.get('git_commitish', 'main'),
                code_compilation_config=dataform_v1beta1.CompilationResult.CodeCompilationConfig(
                    default_database=compilation_result['code_compilation_config']['default_database'],
                    default_schema=compilation_result['code_compilation_config']['default_schema'],
                    assertion_schema=compilation_result['code_compilation_config']['assertion_schema'],
                    vars=compilation_result['code_compilation_config'].get('vars', {})
                )
            )
        )
        
        try:
            response = client.create_compilation_result(request=request)
            logging.info(f"Created compilation result: {response.name}")
            return response.name
        except GoogleAPICallError as e:
            logging.error(f"Failed to create compilation result: {e}")
            raise AirflowException(f"Dataform compilation creation failed: {e}")

    @task(task_id='create_workflow_invocation')
    def create_workflow_invocation(compilation_result_name: str) -> str:
        """
        Create and trigger Dataform workflow invocation.
        
        Args:
            compilation_result_name: Name of the compilation result to use
            
        Returns:
            Workflow invocation name
        """
        if not DATAFORM_AVAILABLE:
            raise AirflowException("google-cloud-dataform package is not installed")
        
        project_id = 'whejna-modelling-sandbox'
        region = 'europe-west3'
        repository_id = 'training-repo'
        
        client = dataform_v1beta1.DataformClient()
        
        parent = client.repository_path(
            project=project_id,
            location=region,
            repository=repository_id
        )
        
        request = dataform_v1beta1.CreateWorkflowInvocationRequest(
            parent=parent,
            workflow_invocation=dataform_v1beta1.WorkflowInvocation(
                compilation_result=compilation_result_name,
                invocation_config=dataform_v1beta1.WorkflowInvocation.InvocationConfig(
                    fully_refresh_incremental_tables_enabled=True
                )
            )
        )
        
        try:
            response = client.create_workflow_invocation(request=request)
            logging.info(f"Created workflow invocation: {response.name}")
            return response.name
        except GoogleAPICallError as e:
            logging.error(f"Failed to create workflow invocation: {e}")
            raise AirflowException(f"Dataform workflow invocation creation failed: {e}")

    class DataformWorkflowSensor(PythonSensor):
        """
        Sensor to monitor Dataform workflow invocation completion status.
        """
        def __init__(
            self,
            workflow_invocation_name: str,
            expected_statuses: list = None,
            **kwargs
        ):
            if expected_statuses is None:
                expected_statuses = ['SUCCEEDED', 'FAILED']
            
            self.workflow_invocation_name = workflow_invocation_name
            self.expected_statuses = expected_statuses
            super().__init__(**kwargs)
        
        def poke(self, context):
            if not DATAFORM_AVAILABLE:
                raise AirflowException("google-cloud-dataform package is not installed")
            
            client = dataform_v1beta1.DataformClient()
            
            try:
                workflow_invocation = client.get_workflow_invocation(
                    name=self.workflow_invocation_name
                )
                
                current_state = workflow_invocation.state.name
                logging.info(f"Workflow invocation state: {current_state}")
                
                if current_state in self.expected_statuses:
                    if current_state == 'FAILED':
                        raise AirflowException("Dataform workflow invocation failed")
                    return True
                
                return False
                
            except GoogleAPICallError as e:
                logging.error(f"Failed to check workflow invocation status: {e}")
                raise AirflowException(f"Failed to check Dataform workflow status: {e}")

    is_workflow_invocation_done = DataformWorkflowSensor(
        task_id='is_workflow_invocation_done',
        workflow_invocation_name="{{ ti.xcom_pull(task_ids='create_workflow_invocation') }}",
        expected_statuses=['SUCCEEDED', 'FAILED'],
        mode='reschedule',
        poke_interval=30,
        timeout=3600
    )

    end = EmptyOperator(task_id='end')

    # Define task dependencies
    start >> parse_input_params
    parse_input_params >> create_compilation_result
    create_compilation_result >> create_workflow_invocation
    create_workflow_invocation >> is_workflow_invocation_done
    is_workflow_invocation_done >> end