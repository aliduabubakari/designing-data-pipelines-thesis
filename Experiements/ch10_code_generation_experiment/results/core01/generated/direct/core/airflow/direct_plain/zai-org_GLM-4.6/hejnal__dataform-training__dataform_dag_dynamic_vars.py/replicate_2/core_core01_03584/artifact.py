from __future__ import annotations

import json
import time
from datetime import datetime
from typing import Any, Dict

from airflow.models.dag import DAG
from airflow.operators.dummy import DummyOperator
from airflow.operators.python import PythonOperator
from airflow.sensors.python import PythonSensor
from airflow.utils.trigger_rule import TriggerRule
from google.cloud import dataform
from google.api_core import exceptions

default_args = {
    "owner": "airflow",
    "depends_on_past": False,
    "start_date": datetime(2024, 1, 1),
    "retries": 0,
    "retry_delay": None,
}

def parse_input_params_function(**context: Any) -> Dict[str, Any]:
    """Parse input parameters and prepare compilation configuration."""
    logical_date = context["logical_date"]
    description_param = context["params"].get("description_param", "default_description")
    
    compilation_config = {
        "git_commitish": "full-version",
        "description_param": description_param,
        "logical_date": logical_date.isoformat(),
    }
    
    # Push compilation result to XCom
    task_instance = context["task_instance"]
    task_instance.xcom_push(key="compilation_result", value=compilation_config)
    
    return compilation_config

def create_compilation_result_function(**context: Any) -> str:
    """Create Dataform compilation result with dynamic parameters."""
    task_instance = context["task_instance"]
    compilation_config = task_instance.xcom_pull(task_ids="parse_input_params", key="compilation_result")
    
    project_id = "whejna-modelling-sandbox"
    region = "europe-west3"
    repository_id = "training-repo"
    
    # Initialize Dataform client
    client = dataform.DataformClient()
    parent = f"projects/{project_id}/locations/{region}/repositories/{repository_id}"
    
    # Create compilation result
    compilation_result = dataform.CompilationResult(
        git_commitish=compilation_config["git_commitish"],
    )
    
    try:
        response = client.create_compilation_result(
            parent=parent,
            compilation_result=compilation_result,
            compilation_result_id=f"compilation-{int(time.time())}"
        )
        
        compilation_result_name = response.name
        task_instance.xcom_push(key="compilation_result_name", value=compilation_result_name)
        
        return compilation_result_name
    except exceptions.GoogleAPICallError as e:
        raise Exception(f"Failed to create compilation result: {e}")

def create_workflow_invocation_function(**context: Any) -> str:
    """Create and trigger Dataform workflow invocation."""
    task_instance = context["task_instance"]
    compilation_result_name = task_instance.xcom_pull(task_ids="create_compilation_result", key="compilation_result_name")
    
    project_id = "whejna-modelling-sandbox"
    region = "europe-west3"
    repository_id = "training-repo"
    
    # Initialize Dataform client
    client = dataform.DataformClient()
    parent = f"projects/{project_id}/locations/{region}/repositories/{repository_id}"
    
    # Create workflow invocation
    workflow_invocation = dataform.WorkflowInvocation(
        compilation_result=compilation_result_name,
        invocation_config=dataform.InvocationConfig(
            fully_refresh_incremental_tables_enabled=True
        )
    )
    
    try:
        response = client.create_workflow_invocation(
            parent=parent,
            workflow_invocation=workflow_invocation,
            workflow_invocation_id=f"workflow-{int(time.time())}"
        )
        
        workflow_invocation_name = response.name
        task_instance.xcom_push(key="workflow_invocation_name", value=workflow_invocation_name)
        
        return workflow_invocation_name
    except exceptions.GoogleAPICallError as e:
        raise Exception(f"Failed to create workflow invocation: {e}")

def check_workflow_invocation_done_function(**context: Any) -> bool:
    """Monitor Dataform workflow invocation completion status."""
    task_instance = context["task_instance"]
    workflow_invocation_name = task_instance.xcom_pull(task_ids="create_workflow_invocation", key="workflow_invocation_name")
    
    project_id = "whejna-modelling-sandbox"
    region = "europe-west3"
    repository_id = "training-repo"
    
    # Initialize Dataform client
    client = dataform.DataformClient()
    
    try:
        response = client.get_workflow_invocation(name=workflow_invocation_name)
        status = response.state
        
        expected_statuses = ["SUCCEEDED", "FAILED"]
        
        if status in expected_statuses:
            if status == "SUCCEEDED":
                print(f"Workflow invocation {workflow_invocation_name} completed successfully")
                return True
            else:
                print(f"Workflow invocation {workflow_invocation_name} failed")
                raise Exception(f"Workflow invocation failed with status: {status}")
        
        print(f"Workflow invocation {workflow_invocation_name} still running with status: {status}")
        return False
        
    except exceptions.GoogleAPICallError as e:
        raise Exception(f"Failed to check workflow invocation status: {e}")

with DAG(
    dag_id="hejnal__dataform-training__dataform_dag_dynamic_vars",
    dag_display_name="data-transformation-pipeline",
    doc_md="""
    Data transformation pipeline using Google Cloud Dataform for data processing 
    with parameter parsing, compilation, workflow invocation, and state monitoring.
    """,
    default_args=default_args,
    schedule_interval=None,
    catchup=False,
    tags=["dataform", "transformation", "gcp"],
) as dag:
    
    start = DummyOperator(
        task_id="start",
        doc_md="Pipeline start marker"
    )
    
    parse_input_params = PythonOperator(
        task_id="parse_input_params",
        python_callable=parse_input_params_function,
        doc_md="Parse input parameters and prepare compilation configuration"
    )
    
    create_compilation_result = PythonOperator(
        task_id="create_compilation_result",
        python_callable=create_compilation_result_function,
        doc_md="Create Dataform compilation result with dynamic parameters"
    )
    
    create_workflow_invocation = PythonOperator(
        task_id="create_workflow_invocation",
        python_callable=create_workflow_invocation_function,
        doc_md="Create and trigger Dataform workflow invocation"
    )
    
    is_workflow_invocation_done = PythonSensor(
        task_id="is_workflow_invocation_done",
        python_callable=check_workflow_invocation_done_function,
        mode="reschedule",
        timeout=3600,  # 1 hour timeout
        poke_interval=30,  # Check every 30 seconds
        doc_md="Monitor Dataform workflow invocation completion status"
    )
    
    end = DummyOperator(
        task_id="end",
        trigger_rule=TriggerRule.ALL_DONE,
        doc_md="Pipeline completion marker"
    )
    
    # Define dependencies
    start >> parse_input_params >> create_compilation_result >> create_workflow_invocation >> is_workflow_invocation_done >> end