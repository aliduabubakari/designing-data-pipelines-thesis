from __future__ import annotations

import json
import time
from datetime import datetime
from typing import Any, Dict

from airflow.models.dag import DAG
from airflow.operators.dummy import DummyOperator
from airflow.operators.python import PythonOperator
from airflow.sensors.python import PythonSensor
from airflow.utils.context import Context

# Default arguments for the DAG
default_args = {
    "owner": "airflow",
    "depends_on_past": False,
    "start_date": datetime(2023, 1, 1),
    "retries": 0,
    "retry_delay": None,
}

# DAG definition
with DAG(
    dag_id="hejnal__dataform-training__dataform_dag_dynamic_vars",
    dag_display_name="data-transformation-pipeline",
    default_args=default_args,
    schedule_interval=None,
    catchup=False,
    tags=["dataform", "transformation"],
) as dag:
    
    # Start marker
    start = DummyOperator(
        task_id="start",
    )

    def parse_input_params_function(**context: Any) -> Dict[str, Any]:
        """Parse input parameters and prepare compilation configuration."""
        logical_date = context.get("logical_date")
        description_param = context.get("params", {}).get("description_param", "default_description")
        
        compilation_result = {
            "git_commitish": "full-version",
            "description_param": description_param,
            "logical_date": logical_date.isoformat() if logical_date else None,
        }
        
        # Push compilation result to XCom for downstream tasks
        context["task_instance"].xcom_push(key="compilation_result", value=compilation_result)
        return compilation_result

    # Parse input parameters
    parse_input_params = PythonOperator(
        task_id="parse_input_params",
        python_callable=parse_input_params_function,
    )

    def create_compilation_result_function(**context: Any) -> str:
        """Create Dataform compilation result with dynamic parameters."""
        # Get compilation result from previous task
        ti = context["task_instance"]
        compilation_result = ti.xcom_pull(task_ids="parse_input_params", key="compilation_result")
        
        # Simulate creating compilation result in Dataform
        project_id = "whejna-modelling-sandbox"
        region = "europe-west3"
        repository_id = "training-repo"
        
        # In a real implementation, this would call Google Cloud Dataform API
        compilation_result_name = f"projects/{project_id}/locations/{region}/repositories/{repository_id}/compilationResults/compilation_{int(time.time())}"
        
        # Store the compilation result name for downstream tasks
        ti.xcom_push(key="compilation_result_name", value=compilation_result_name)
        
        print(f"Created compilation result: {compilation_result_name}")
        print(f"Compilation parameters: {compilation_result}")
        
        return compilation_result_name

    # Create compilation result
    create_compilation_result = PythonOperator(
        task_id="create_compilation_result",
        python_callable=create_compilation_result_function,
    )

    def create_workflow_invocation_function(**context: Any) -> str:
        """Create and trigger Dataform workflow invocation."""
        # Get compilation result name from previous task
        ti = context["task_instance"]
        compilation_result_name = ti.xcom_pull(task_ids="create_compilation_result", key="compilation_result_name")
        
        # Simulate creating workflow invocation in Dataform
        project_id = "whejna-modelling-sandbox"
        region = "europe-west3"
        repository_id = "training-repo"
        
        # In a real implementation, this would call Google Cloud Dataform API
        workflow_invocation_name = f"projects/{project_id}/locations/{region}/repositories/{repository_id}/workflowInvocations/workflow_{int(time.time())}"
        
        # Store the workflow invocation name for monitoring
        ti.xcom_push(key="workflow_invocation_name", value=workflow_invocation_name)
        ti.xcom_push(key="workflow_status", value="RUNNING")
        
        print(f"Created workflow invocation: {workflow_invocation_name}")
        print(f"Using compilation result: {compilation_result_name}")
        print(f"Configuration: asynchronous=true, fully_refresh_incremental_tables_enabled=true")
        
        return workflow_invocation_name

    # Create workflow invocation
    create_workflow_invocation = PythonOperator(
        task_id="create_workflow_invocation",
        python_callable=create_workflow_invocation_function,
    )

    def check_workflow_invocation_status(**context: Any) -> bool:
        """Check if workflow invocation is complete."""
        ti = context["task_instance"]
        workflow_invocation_name = ti.xcom_pull(task_ids="create_workflow_invocation", key="workflow_invocation_name")
        
        # Simulate checking workflow status
        # In a real implementation, this would query Google Cloud Dataform API
        current_status = ti.xcom_pull(task_ids="create_workflow_invocation", key="workflow_status", default_value="RUNNING")
        
        # Simulate status progression (for demo purposes)
        if current_status == "RUNNING":
            # Simulate completion after some time
            execution_date = context.get("execution_date")
            if execution_date and (datetime.now() - execution_date).seconds > 10:
                current_status = "SUCCEEDED"
                ti.xcom_push(key="workflow_status", value=current_status)
        
        expected_statuses = ["SUCCEEDED", "FAILED"]
        is_done = current_status in expected_statuses
        
        print(f"Workflow {workflow_invocation_name} status: {current_status}")
        print(f"Is workflow done: {is_done}")
        
        return is_done

    # Monitor workflow invocation completion
    is_workflow_invocation_done = PythonSensor(
        task_id="is_workflow_invocation_done",
        python_callable=check_workflow_invocation_status,
        mode="reschedule",
        poke_interval=30,
        timeout=3600,
        soft_fail=False,
    )

    # End marker
    end = DummyOperator(
        task_id="end",
    )

    # Define task dependencies
    start >> parse_input_params >> create_compilation_result >> create_workflow_invocation >> is_workflow_invocation_done >> end