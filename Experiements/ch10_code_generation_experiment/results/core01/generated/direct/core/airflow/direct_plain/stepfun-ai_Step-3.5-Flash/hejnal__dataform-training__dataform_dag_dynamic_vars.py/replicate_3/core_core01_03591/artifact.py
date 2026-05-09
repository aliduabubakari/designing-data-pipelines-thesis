from airflow import DAG
from airflow.decorators import task
from airflow.sensors.base import BaseSensorOperator
from airflow.utils.dates import days_ago
from airflow.utils.trigger_rule import TriggerRule
from google.auth import default
from google.auth.transport.requests import AuthorizedSession
from datetime import timedelta
import json
import requests

# Dataform constants
DATAFORM_PROJECT_ID = "whejna-modelling-sandbox"
DATAFORM_REGION = "europe-west3"
DATAFORM_REPOSITORY_ID = "training-repo"
GIT_COMMITISH = "full-version"
ASYNCHRONOUS = True
FULLY_REFRESH_INCREMENTAL_TABLES_ENABLED = True
EXPECTED_STATUSES = ["SUCCEEDED", "FAILED"]
DATAFORM_API_BASE = f"https://dataform.googleapis.com/v1beta1/projects/{DATAFORM_PROJECT_ID}/locations/{DATAFORM_REGION}/repositories/{DATAFORM_REPOSITORY_ID}"

default_args = {
    "owner": "airflow",
    "depends_on_past": False,
    "retries": 0,
    "retry_delay": timedelta(minutes=0),
    "email_on_failure": False,
    "email_on_retry": False,
}

with DAG(
    dag_id="hejnal__dataform-training__dataform_dag_dynamic_vars",
    description="Data transformation pipeline using Google Cloud Dataform",
    schedule_interval=None,
    catchup=False,
    default_args=default_args,
    start_date=days_ago(1),
    tags=["dataform", "training"],
) as dag:

    @task
    def start():
        """Pipeline start marker"""
        return "Pipeline started"

    @task
    def parse_input_params(description_param: str = None, logical_date=None, **context):
        """
        Parse input parameters and prepare compilation configuration.
        
        Args:
            description_param: Parameter passed via DAG run configuration
            logical_date: Airflow execution date (ds_nodash or similar)
        """
        # Get description_param from DAG run conf or use default
        if description_param is None:
            description_param = context.get("dag_run").conf.get("description_param", "default_description")
        
        # Get logical_date from context
        if logical_date is None:
            logical_date = context.get("logical_date").strftime("%Y-%m-%d")
        
        compilation_config = {
            "git_commitish": GIT_COMMITISH,
            "description": description_param,
            "logical_date": logical_date,
        }
        return compilation_config

    @task
    def create_compilation_result(compilation_config: dict):
        """
        Create Dataform compilation result with dynamic parameters.
        
        Args:
            compilation_config: Configuration from parse_input_params
        """
        credentials, project = default()
        session = AuthorizedSession(credentials)
        
        url = f"{DATAFORM_API_BASE}/compilationResults"
        headers = {"Content-Type": "application/json"}
        
        response = session.post(url, headers=headers, json=compilation_config)
        response.raise_for_status()
        
        compilation_result = response.json()
        compilation_result_name = compilation_result.get("name")
        
        if not compilation_result_name:
            raise ValueError("Compilation result name not found in response")
        
        return compilation_result_name

    @task
    def create_workflow_invocation(compilation_result_name: str):
        """
        Create and trigger Dataform workflow invocation.
        
        Args:
            compilation_result_name: Reference to compilation result
        """
        credentials, project = default()
        session = AuthorizedSession(credentials)
        
        url = f"{DATAFORM_API_BASE}/workflowInvocations"
        headers = {"Content-Type": "application/json"}
        
        body = {
            "compilation_result": compilation_result_name,
            "async": ASYNCHRONOUS,
            "fully_refresh_incremental_tables_enabled": FULLY_REFRESH_INCREMENTAL_TABLES_ENABLED,
        }
        
        response = session.post(url, headers=headers, json=body)
        response.raise_for_status()
        
        workflow_invocation = response.json()
        workflow_invocation_name = workflow_invocation.get("name")
        
        if not workflow_invocation_name:
            raise ValueError("Workflow invocation name not found in response")
        
        return workflow_invocation_name

    class DataformWorkflowInvocationSensor(BaseSensorOperator):
        """
        Sensor that polls Dataform workflow invocation until completion.
        """
        def __init__(
            self,
            workflow_invocation_name: str,
            expected_statuses: list = None,
            project_id: str = DATAFORM_PROJECT_ID,
            region: str = DATAFORM_REGION,
            repository_id: str = DATAFORM_REPOSITORY_ID,
            **kwargs,
        ):
            super().__init__(**kwargs)
            self.workflow_invocation_name = workflow_invocation_name
            self.expected_statuses = expected_statuses or EXPECTED_STATUSES
            self.project_id = project_id
            self.region = region
            self.repository_id = repository_id
            
        def poke(self, context):
            credentials, project = default()
            session = AuthorizedSession(credentials)
            
            url = f"https://dataform.googleapis.com/v1beta1/{self.workflow_invocation_name}"
            
            try:
                response = session.get(url)
                response.raise_for_status()
                invocation = response.json()
                status = invocation.get("state")
                
                self.log.info(f"Workflow invocation status: {status}")
                
                if status in self.expected_statuses:
                    return True
                return False
            except requests.exceptions.HTTPError as e:
                if e.response.status_code == 404:
                    self.log.warning(f"Workflow invocation not found: {self.workflow_invocation_name}")
                    return False
                raise

    @task
    def end():
        """Pipeline completion marker"""
        return "Pipeline completed"

    # Define task flow
    pipeline_start = start()
    parsed_params = parse_input_params()
    compilation_result = create_compilation_result(parsed_params)
    workflow_invocation = create_workflow_invocation(compilation_result)
    
    workflow_sensor = DataformWorkflowInvocationSensor(
        task_id="is_workflow_invocation_done",
        workflow_invocation_name=workflow_invocation,
        expected_statuses=EXPECTED_STATUSES,
        poke_interval=60,
        timeout=60 * 60,  # 60 minutes timeout
        mode="reschedule",
    )
    
    pipeline_end = end()
    
    # Set dependencies
    pipeline_start >> parsed_params >> compilation_result >> workflow_invocation >> workflow_sensor >> pipeline_end