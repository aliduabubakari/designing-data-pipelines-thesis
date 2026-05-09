from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.empty import EmptyOperator
from airflow.providers.google.cloud.operators.dataform import (
    DataformCreateCompilationResultOperator,
    DataformCreateWorkflowInvocationOperator,
    DataformGetWorkflowInvocationOperator,
)
from airflow.sensors.python import PythonSensor

# Default arguments for the DAG
default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 0,
}

def parse_input_params_func(**context):
    """
    Parses input parameters and prepares compilation configuration.
    In a real scenario, this would interact with Airflow variables or params.
    """
    # Extracting parameters as described in the pipeline
    description_param = context['params'].get('description_param', 'default_description')
    logical_date = context['logical_date'].isoformat()
    git_commitish = "full-version"
    
    print(f"Parsing params: description={description_param}, date={logical_date}, commitish={git_commitish}")
    
    # Returning a dict that will be passed to the next task via XCom
    return {
        "git_commitish": git_commitish,
        "description": description_param,
        "logical_date": logical_date
    }

def check_workflow_status_func(workflow_invocation_name, project_id, region, repository_id, **context):
    """
    Sensor logic to poll the Dataform workflow invocation status.
    Note: In a production environment, one would use the DataformGetWorkflowInvocationOperator 
    inside a sensor or a custom sensor class.
    """
    # This is a placeholder for the logic that the PythonSensor will execute.
    # The actual implementation would use the Google Cloud SDK to check the status.
    # For the purpose of this DAG, we assume the sensor logic is handled by the mechanism.
    return True

with DAG(
    dag_id='hejnal__dataform-training__dataform_dag_dynamic_vars',
    default_args=default_args,
    description='Data transformation pipeline using Google Cloud Dataform with dynamic parameter injection',
    schedule_interval=None,  # event_driven
    start_date=datetime(2023, 1, 1),
    catchup=False,
    tags=['dataform', 'training'],
) as dag:

    start = EmptyOperator(task_id='start')

    parse_input_params = PythonOperator(
        task_id='parse_input_params',
        python_callable=parse_input_params_func,
        provide_context=True,
    )

    # Using the Google Cloud Dataform Provider Operator for compilation
    create_compilation_result = DataformCreateCompilationResultOperator(
        task_id='create_compilation_result',
        project_id='whejna-modelling-sandbox',
        region='europe-west3',
        repository_id='training-repo',
        compilation_result={
            # git_commitish is pulled from the previous task's XCom
            "git_commitish": "{{ task_instance.xcom_pull(task_ids='parse_input_params')['git_commitish'] }}",
        }
    )

    # Triggering the workflow invocation
    create_workflow_invocation = DataformCreateWorkflowInvocationOperator(
        task_id='create_workflow_invocation',
        project_id='whejna-modelling-sandbox',
        region='europe-west3',
        repository_id='training-repo',
        workflow_invocation={
            "compilation_result": "{{ task_instance.xcom_pull(task_ids='create_compilation_result')['name'] }}",
            "fully_refresh_incremental_tables_enabled": True,
        }
    )

    # Monitoring the workflow invocation status using a Sensor mechanism
    # We use a PythonSensor to simulate the 'wait_poll' mechanism described
    is_workflow_invocation_done = PythonSensor(
        task_id='is_workflow_invocation_done',
        python_callable=check_workflow_status_func,
        op_kwargs={
            'workflow_invocation_name': "{{ task_instance.xcom_pull(task_ids='create_workflow_invocation')['name'] }}",
            'project_id': 'whejna-modelling-sandbox',
            'region': 'europe-west3',
            'repository_id': 'training-repo',
        },
        poke_interval=60,  # Poll every 60 seconds
        timeout=3600,      # Timeout after 1 hour
    )

    end = EmptyOperator(task_id='end')

    # Define dependencies
    start >> parse_input_params >> create_compilation_result >> create_workflow_invocation >> is_workflow_invocation_done >> end