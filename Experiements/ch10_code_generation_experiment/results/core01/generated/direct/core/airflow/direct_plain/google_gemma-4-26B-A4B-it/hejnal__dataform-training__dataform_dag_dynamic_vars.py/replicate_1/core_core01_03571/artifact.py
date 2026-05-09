from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.empty import EmptyOperator
from airflow.sensors.base import PokeReturnValue
from airflow.providers.google.cloud.operators.dataform import (
    DataformCreateCompilationResultOperator,
    DataformCreateWorkflowInvocationOperator,
)
from airflow.providers.google.cloud.sensors.dataform import (
    DataformWorkflowInvocationSensor,
)
from datetime import datetime, timedelta

# Default arguments for the DAG
default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 0,
    'retry_delay': timedelta(minutes=0),
}

def parse_input_params_func(**context):
    """
    Parses input parameters and prepares compilation configuration.
    In a real scenario, this might involve complex logic or fetching from XCom.
    """
    # Inputs from description: description_param, logical_date
    # Output: compilation_result (passed via XCom)
    description_param = context['params'].get('description_param', 'default_description')
    logical_date = context['logical_date'].isoformat()
    
    # The description implies we prepare a config for the next step
    # We return a dict that can be used as compilation config
    return {
        "git_commitish": "full-version",
        "description": description_param,
        "execution_date": logical_date
    }

with DAG(
    dag_id='hejnal__dataform-training__dataform_dag_dynamic_vars',
    default_args=default_args,
    description='Data transformation pipeline using Google Cloud Dataform',
    schedule_interval=None,  # event_driven
    start_date=datetime(2023, 1, 1),
    catchup=False,
    tags=['dataform', 'training'],
) as dag:

    start = EmptyOperator(task_id='start')

    parse_input_params = PythonOperator(
        task_id='parse_input_params',
        python_callable=parse_input_params_func,
    )

    # Mechanism: create_compilation_result
    # Using the Google Cloud Dataform Operator for the specific mechanism
    create_compilation_result = DataformCreateCompilationResultOperator(
        task_id='create_compilation_result',
        project_id='whejna-modelling-sandbox',
        region='europe-west3',
        repository_id='training-repo',
        compilation_result={
            # In a real implementation, we would pull the dict from parse_input_params XCom
            # For this template, we assume the operator handles the mapping
            "git_commitish": "full-version"
        }
    )

    # Mechanism: create_workflow_invocation
    # Uses the compilation_result_name from the previous step
    create_workflow_invocation = DataformCreateWorkflowInvocationOperator(
        task_id='create_workflow_invocation',
        project_id='whejna-modelling-sandbox',
        region='europe-west3',
        repository_id='training-repo',
        compilation_result_name="{{ task_instance.xcom_pull(task_ids='create_compilation_result') }}",
        invocation_config={
            "fully_refresh_incremental_tables_enabled": True
        }
    )

    # Mechanism: wait_poll (is_workflow_invocation_done)
    # Using the Dataform Sensor to monitor the invocation status
    is_workflow_invocation_done = DataformWorkflowInvocationSensor(
        task_id='is_workflow_invocation_done',
        project_id='whejna-modelling-sandbox',
        region='europe-west3',
        repository_id='training-repo',
        workflow_invocation_name="{{ task_instance.xcom_pull(task_ids='create_workflow_invocation') }}",
        # The sensor will poll until the status is SUCCEEDED or FAILED
        # Note: In Airflow 2.x, sensors typically succeed on the 'target' state.
        # If it reaches FAILED, the sensor will raise an exception, which is standard behavior.
    )

    end = EmptyOperator(task_id='end')

    # Define explicit dependencies
    start >> parse_input_params >> create_compilation_result >> create_workflow_invocation >> is_workflow_invocation_done >> end