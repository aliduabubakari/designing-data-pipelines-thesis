from prefect import flow, task
from prefect.tasks import task_input_hash
from typing import Dict, Any, Optional
import time
from datetime import datetime

@task(cache_key_fn=task_input_hash, retries=0)
def parse_input_params(description_param: str, logical_date: str) -> Dict[str, Any]:
    """
    Parse input parameters and prepare compilation configuration
    """
    # This would typically parse and validate input parameters
    # For this example, we'll create a simple compilation config
    compilation_config = {
        "git_commitish": "full-version",
        "params": {
            "description_param": description_param,
            "logical_date": logical_date
        }
    }
    return compilation_config

@task(retries=0)
def create_compilation_result(compilation_result: Dict[str, Any]) -> str:
    """
    Create Dataform compilation result with dynamic parameters
    """
    # In a real implementation, this would call Google Cloud Dataform API
    # For demonstration, we'll simulate creating a compilation result
    project_id = "whejna-modelling-sandbox"
    region = "europe-west3"
    repository_id = "training-repo"
    
    # Simulate API call to create compilation result
    # This would typically use google-cloud-dataform library
    compilation_result_name = f"projects/{project_id}/locations/{region}/repositories/{repository_id}/compilationResults/simulated_result_{int(time.time())}"
    
    print(f"Created compilation result: {compilation_result_name}")
    return compilation_result_name

@task(retries=0)
def create_workflow_invocation(compilation_result_name: str) -> str:
    """
    Create and trigger Dataform workflow invocation
    """
    # In a real implementation, this would call Google Cloud Dataform API
    # For demonstration, we'll simulate creating a workflow invocation
    project_id = "whejna-modelling-sandbox"
    region = "europe-west3"
    repository_id = "training-repo"
    
    # Simulate API call to create workflow invocation
    workflow_invocation_name = f"projects/{project_id}/locations/{region}/repositories/{repository_id}/workflowInvocations/simulated_invocation_{int(time.time())}"
    
    print(f"Created workflow invocation: {workflow_invocation_name}")
    print("Workflow invocation triggered asynchronously")
    return workflow_invocation_name

@task(retries=0)
def is_workflow_invocation_done(workflow_invocation_name: str) -> bool:
    """
    Monitor Dataform workflow invocation completion status
    """
    # This would implement a polling mechanism to check workflow status
    # For demonstration, we'll simulate polling with a simple wait
    
    project_id = "whejna-modelling-sandbox"
    region = "europe-west3"
    repository_id = "training-repo"
    expected_statuses = ["SUCCEEDED", "FAILED"]
    
    print(f"Monitoring workflow invocation: {workflow_invocation_name}")
    
    # Simulate polling - in real implementation, this would call Dataform API
    for i in range(5):  # Simulate 5 polling attempts
        print(f"Polling attempt {i+1}...")
        time.sleep(2)  # Wait between polls
        
        # Simulate eventual completion
        if i == 3:
            print("Workflow invocation completed with status: SUCCEEDED")
            return True
    
    return False

@flow(name="data-transformation-pipeline")
def data_transformation_pipeline(description_param: str = "default_description", logical_date: str = None):
    """
    Data transformation pipeline using Google Cloud Dataform
    """
    if logical_date is None:
        logical_date = datetime.now().isoformat()
    
    print("Starting data transformation pipeline...")
    
    # Parse input parameters
    compilation_config = parse_input_params(description_param, logical_date)
    
    # Create compilation result
    compilation_result_name = create_compilation_result(compilation_config)
    
    # Create workflow invocation
    workflow_invocation_name = create_workflow_invocation(compilation_result_name)
    
    # Monitor workflow completion
    is_done = is_workflow_invocation_done(workflow_invocation_name)
    
    if is_done:
        print("Pipeline completed successfully")
    else:
        print("Pipeline monitoring timed out")
    
    print("Data transformation pipeline finished")

if __name__ == "__main__":
    # Event-driven execution - no fixed schedule
    # For deployment scheduling, use Prefect deployment configuration
    data_transformation_pipeline()