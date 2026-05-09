from datetime import datetime
from typing import Dict, Any

from airflow.models.dag import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.amazon.aws.operators.s3 import S3CreateObjectOperator
from airflow.providers.http.operators.http import SimpleHttpOperator
from airflow.providers.slack.operators.slack import SlackAPIPostOperator
from airflow.providers.apache.spark.operators.spark_submit import SparkSubmitOperator
from airflow.sensors.filesystem import FileSensor
from airflow.models.param import Param
from airflow.utils.trigger_rule import TriggerRule

default_args = {
    "owner": "airflow",
    "depends_on_past": False,
    "start_date": datetime(2022, 1, 1),
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
}

def validate_params(**context: Dict[str, Any]) -> str:
    """Validate pipeline parameters"""
    params = context["params"]
    if "color" not in params:
        raise ValueError("Parameter 'color' is required")
    return "params_validated"

def download_mondo_from_github(**context: Dict[str, Any]) -> str:
    """Download Mondo OBO file from GitHub releases"""
    import requests
    import os
    from airflow.models import Variable
    
    # Get latest release from GitHub API
    response = requests.get("https://api.github.com/repos/monarch-initiative/mondo/releases/latest")
    response.raise_for_status()
    release_data = response.json()
    
    # Find the OBO file in assets
    obo_url = None
    version = release_data["tag_name"]
    for asset in release_data["assets"]:
        if asset["name"].endswith(".obo"):
            obo_url = asset["browser_download_url"]
            break
    
    if not obo_url:
        raise ValueError("No OBO file found in latest release")
    
    # Download the file
    response = requests.get(obo_url)
    response.raise_for_status()
    
    # Save to temporary location
    temp_path = f"/tmp/mondo_{version}.obo"
    with open(temp_path, "wb") as f:
        f.write(response.content)
    
    # Store version in XCom
    context["task_instance"].xcom_push(key="mondo_version", value=version)
    context["task_instance"].xcom_push(key="mondo_file_path", value=temp_path)
    
    return temp_path

with DAG(
    dag_id="etl_import_mondo",
    default_args=default_args,
    schedule_interval=None,
    catchup=False,
    params={
        "color": Param("blue", type="string", description="Color parameter for publishing"),
    },
    tags=["bioinformatics", "etl", "mondo"],
    description="ETL pipeline for importing Mondo ontology data",
) as dag:
    
    params_validate = PythonOperator(
        task_id="params_validate",
        python_callable=validate_params,
    )
    
    download_mondo_terms = PythonOperator(
        task_id="download_mondo_terms",
        python_callable=download_mondo_from_github,
    )
    
    upload_to_s3 = S3CreateObjectOperator(
        task_id="upload_mondo_to_s3",
        aws_conn_id="aws_default",
        bucket="cqgc-{{ params.env }}-app-datalake",
        key="raw/landing/mondo/mondo.obo",
        data="{{ ti.xcom_pull(task_ids='download_mondo_terms', key='mondo_file_path') }}",
        replace=True,
    )
    
    normalized_mondo_terms = SparkSubmitOperator(
        task_id="normalized_mondo_terms",
        application="",
        conn_id="spark_default",
        java_class="bio.ferlab.HPOMain",
        driver_memory="4g",
        executor_memory="4g",
        executor_cores="2",
        num_executors="4",
        name="normalize_mondo_terms",
        conf={
            "spark.kubernetes.context": "ETL",
            "spark.kubernetes.namespace": "default",
        },
        application_args=[
            "--input", "s3://cqgc-{{ params.env }}-app-datalake/raw/landing/mondo/mondo-base.obo",
            "--output", "s3://cqgc-{{ params.env }}-app-datalake/public/mondo_terms",
            "--exclude-root", "MONDO:0700096",
            "--version", "{{ ti.xcom_pull(task_ids='download_mondo_terms', key='mondo_version') }}",
        ],
    )
    
    index_mondo_terms = SparkSubmitOperator(
        task_id="index_mondo_terms",
        application="",
        conn_id="spark_default",
        java_class="bio.ferlab.clin.etl.es.Indexer",
        driver_memory="2g",
        executor_memory="2g",
        executor_cores="1",
        num_executors="1",
        name="index_mondo_terms",
        conf={
            "spark.kubernetes.context": "ETL",
            "spark.kubernetes.namespace": "default",
        },
        application_args=[
            "--input", "s3://cqgc-{{ params.env }}-app-datalake/public/mondo_terms",
            "--index-name", "mondo",
            "--index-type", "mondo_terms",
            "--template", "mondo_terms_template.json",
            "--config", "config/{{ params.env }}.conf",
            "--version", "{{ ti.xcom_pull(task_ids='download_mondo_terms', key='mondo_version') }}",
        ],
    )
    
    publish_mondo = SparkSubmitOperator(
        task_id="publish_mondo",
        application="",
        conn_id="spark_default",
        driver_memory="2g",
        executor_memory="2g",
        executor_cores="1",
        num_executors="1",
        name="publish_mondo",
        application_args=[
            "--color", "{{ params.color }}",
            "--version", "{{ ti.xcom_pull(task_ids='download_mondo_terms', key='mondo_version') }}",
            "--index", "mondo",
        ],
    )
    
    slack_notification = SlackAPIPostOperator(
        task_id="slack",
        slack_conn_id="slack_default",
        channel="#data-pipelines",
        text=(
            "Mondo ETL pipeline completed successfully! "
            f"Version: {{{{ ti.xcom_pull(task_ids='download_mondo_terms', key='mondo_version') }}}}"
        ),
        username="Airflow",
    )
    
    # Define task dependencies
    params_validate >> download_mondo_terms >> upload_to_s3 >> normalized_mondo_terms
    normalized_mondo_terms >> index_mondo_terms >> publish_mondo >> slack_notification