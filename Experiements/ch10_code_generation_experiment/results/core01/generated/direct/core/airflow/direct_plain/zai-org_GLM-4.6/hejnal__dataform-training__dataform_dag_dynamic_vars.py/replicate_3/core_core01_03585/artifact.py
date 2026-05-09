from __future__ import annotations

import json
import time
from datetime import datetime
from typing import Any

from airflow.models.dag import DAG
from airflow.operators.python import PythonOperator
from airflow.sensors.python import PythonSensor
from airflow.utils.trigger_rule import TriggerRule
from google.api_core import exceptions
from google.cloud import dataform_v1beta1
from google.oauth2 import service_account

# Default arguments for the DAG
default_args = {
    "owner": "airflow",
    "depends_on_past": False,
    "start_date": datetime(2024, 1, 1),
    "retries": 0,
    "retry_delay": 0,
}

# Constants for Google Cloud Dataform
PROJECT_ID = "whejna-modelling-sandbox"
REGION = "europe-west3"
REPOSITORY_ID = "training-repo"
EXPECTED_STATUSES = ["SUCCEEDED", "FAILED"]


def parse_input_params_function(**context: Any) -> dict[str, Any]:
    """Parse input parameters and prepare compilation configuration."""
    logical_date = context["logical_date"]
    description_param = context.get("params", {}).get("description_param", "default_description")
    
    compilation_result = {
        "git_commitish": "full-version",
        "description_param": description_param,
        "logical_date": logical_date.isoformat(),
    }
    
    # Push compilation result to XCom for downstream tasks
    task_instance = context["task_instance"]
    task_instance.xcom_push(key="compilation_result", value=compilation_result)
    
    return compilation_result


def create_compilation_result_function(**context: Any) -> str:
    """Create Dataform compilation result with dynamic parameters."""
    task_instance = context["task_instance"]
    compilation_result = task_instance.xcom_pull(task_ids="parse_input_params", key="compilation_result")
    
    if not compilation_result:
        raise ValueError("No compilation result found from parse_input_params task")
    
    # Initialize Dataform client
    client = dataform_v1beta1.DataformClient()
    parent = f"projects/{PROJECT_ID}/locations/{REGION}/repositories/{REPOSITORY_ID}"
    
    # Create compilation result request
    compilation_result_request = dataform_v1beta1.CompilationResult()
    compilation_result_request.git_commitish = compilation_result["git_commitish"]
    
    try:
        response = client.create_compilation_result(
            parent=parent,
            compilation_result=compilation_result_request,
        )
        compilation_result_name = response.name
        
        # Push compilation result name to XCom
        task_instance.xcom_push(key="compilation_result_name", value=compilation_result_name)
        
        return compilation_result_name
    except exceptions.GoogleAPICallError as e:
        raise Exception(f"Failed to create compilation result: {e}")


def create_workflow_invocation_function(**context: Any) -> str:
    """Create and trigger Dataform workflow invocation."""
    task_instance = context["task_instance"]
    compilation_result_name = task_instance.xcom_pull(
        task_ids="create_compilation_result", key="compilation_result_name"
    )
    
    if not compilation_result_name:
        raise ValueError("No compilation result name found from create_compilation_result task")
    
    # Initialize Dataform client
    client = dataform_v1beta1.DataformClient()
    parent = f"projects/{PROJECT_ID}/locations/{REGION}/repositories/{REPOSITORY_ID}"
    
    # Create workflow invocation request
    workflow_invocation = dataform_v1beta1.WorkflowInvocation()
    workflow_invocation.compilation_result = compilation_result_name
    workflow_invocation.invocation_config = dataform_v1beta1.InvocationConfig(
        fully_refresh_incremental_tables_enabled=True,
    )
    
    try:
        response = client.create_workflow_invocation(
            parent=parent,
            workflow_invocation=workflow_invocation,
        )
        workflow_invocation_name = response.name
        
        # Push workflow invocation name to XCom
        task_instance.xcom_push(key="workflow_invocation_name", value=workflow_invocation_name)
        
        return workflow_invocation_name
    except exceptions.GoogleAPICallError as e:
        raise Exception(f"Failed to create workflow invocation: {e}")


def check_workflow_invocation_done_function(**context: Any) -> bool:
    """Monitor Dataform workflow invocation completion status."""
    task_instance = context["task_instance"]
    workflow_invocation_name = task_instance.xcom_pull(
        task_ids="create_workflow_invocation", key="workflow_invocation_name"
    )
    
    if not workflow_invocation_name:
        raise ValueError("No workflow invocation name found from create_workflow_invocation task")
    
    # Initialize Dataform client
    client = dataform_v1beta1.DataformClient()
    
    try:
        response = client.get_workflow_invocation(name=workflow_invocation_name)
        current_state = dataform_v1beta1.WorkflowInvocation.State(response.state).name
        
        if current_state in EXPECTED_STATUSES:
            if current_state == "SUCCEEDED":
                return True
            elif current_state == "FAILED":
                raise Exception(f"Workflow invocation failed: {workflow_invocation_name}")
        
        return False
    except exceptions.GoogleAPICallError as e:
        raise Exception(f"Failed to check workflow invocation status: {e}")


with DAG(
    dag_id="hejnal__dataform-training__dataform_dag_dynamic_vars",
    dag_display_name="data-transformation-pipeline",
    description="Data transformation pipeline using Google Cloud Dataform for data processing with parameter parsing, compilation, workflow invocation, and state monitoring",
    default_args=default_args,
    schedule_interval=None,  # Event-driven
    catchup=False,
    tags=["dataform", "transformation", "google-cloud"],
) as dag:
    
    # Start task
    start = PythonOperator(
        task_id="start",
        python_callable=lambda: True,
    )
    
    # Parse input parameters
    parse_input_params = PythonOperator(
        task_id="parse_input_params",
        python_callable=parse_input_params_function,
    )
    
    # Create compilation result
    create_compilation_result = PythonOperator(
        task_id="create_compilation_result",
        python_callable=create_compilation_result_function,
    )
    
    # Create workflow invocation
    create_workflow_invocation = PythonOperator(
        task_id="create_workflow_invocation",
        python_callable=create_workflow_invocation_function,
    )
    
    # Check if workflow invocation is done
    is_workflow_invocation_done = PythonSensor(
        task_id="is_workflow_invocation_done",
        python_callable=check_workflow_invocation_done_function,
        mode="reschedule",
        poke_interval=30,  # Check every 30 seconds
        timeout=3600,  # Timeout after 1 hour
    )
    
    # End task
    end = PythonOperator(
        task_id="end",
        python_callable=lambda: True,
        trigger_rule=TriggerRule.ALL_DONE,
    )
    
    # Define dependencies
    start >> parse_input_params >> create_compilation_result >> create_workflow_invocation >> is_workflow_invocation_done >> end