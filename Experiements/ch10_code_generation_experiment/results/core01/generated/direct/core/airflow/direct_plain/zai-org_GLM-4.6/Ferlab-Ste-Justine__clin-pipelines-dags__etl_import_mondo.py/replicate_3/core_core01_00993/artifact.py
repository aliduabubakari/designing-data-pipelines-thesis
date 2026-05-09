from datetime import datetime
from typing import Any

from airflow.models.dag import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.amazon.aws.operators.s3 import S3CreateObjectOperator
from airflow.providers.http.operators.http import SimpleHttpOperator
from airflow.providers.spark.operators.spark_submit import SparkSubmitOperator
from airflow.providers.slack.operators.slack import SlackAPIPostOperator
from airflow.sensors.filesystem import FileSensor
from airflow.utils.context import Context

default_args = {
    "owner": "airflow",
    "depends_on_past": False,
    "start_date": datetime(2022, 1, 1),
    "email_on_failure": False,
    "email_on_retry": False,
    "retries": 0,
    "catchup": False,
}


def validate_params(**kwargs: Any) -> str:
    """Validate pipeline parameters."""
    params = kwargs["params"]
    if "color" not in params:
        raise ValueError("Parameter 'color' is required")
    return f"Validated color: {params['color']}"


def download_mondo_from_github(**kwargs: Any) -> str:
    """Download Mondo OBO file from GitHub releases."""
    import requests
    import tempfile
    import os
    
    # Get latest release from GitHub API
    response = requests.get("https://api.github.com/repos/monarch-initiative/mondo/releases/latest")
    response.raise_for_status()
    release_data = response.json()
    
    # Find OBO file asset
    obo_asset = None
    for asset in release_data["assets"]:
        if asset["name"].endswith(".obo"):
            obo_asset = asset
            break
    
    if not obo_asset:
        raise ValueError("No OBO file found in latest release")
    
    # Download the file
    response = requests.get(obo_asset["browser_download_url"])
    response.raise_for_status()
    
    # Save to temporary location
    with tempfile.NamedTemporaryFile(mode="wb", suffix=".obo", delete=False) as f:
        f.write(response.content)
        temp_path = f.name
    
    # Store version in XCom
    kwargs["ti"].xcom_push(key="mondo_version", value=release_data["tag_name"])
    return temp_path


def upload_to_s3(**kwargs: Any) -> None:
    """Upload downloaded Mondo file to S3."""
    import boto3
    import os
    
    ti = kwargs["ti"]
    temp_path = ti.xcom_pull(task_ids="download_mondo_terms", key="return_value")
    mondo_version = ti.xcom_pull(task_ids="download_mondo_terms", key="mondo_version")
    
    if not temp_path or not os.path.exists(temp_path):
        raise ValueError("No Mondo file found to upload")
    
    # Get environment from params or default to dev
    env = kwargs["params"].get("env", "dev")
    bucket_name = f"cqgc-{env}-app-datalake"
    s3_key = f"raw/landing/mondo/mondo-{mondo_version}.obo"
    
    s3_client = boto3.client("s3")
    s3_client.upload_file(temp_path, bucket_name, s3_key)
    
    # Store S3 path in XCom
    ti.xcom_push(key="s3_path", value=f"s3://{bucket_name}/{s3_key}")
    
    # Clean up temp file
    os.unlink(temp_path)


with DAG(
    dag_id="etl_import_mondo",
    default_args=default_args,
    schedule_interval=None,
    catchup=False,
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
    
    upload_mondo_to_s3 = PythonOperator(
        task_id="upload_mondo_to_s3",
        python_callable=upload_to_s3,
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
        application_args=[
            "--input", "{{ ti.xcom_pull(task_ids='upload_mondo_to_s3', key='s3_path') }}",
            "--output", "public/mondo_terms",
            "--exclude_root", "MONDO:0700096",
        ],
        conf={
            "spark.kubernetes.context": "ETL",
            "spark.kubernetes.namespace": "default",
        },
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
        application_args=[
            "--input", "public/mondo_terms",
            "--index_name", "mondo",
            "--index_type", "mondo_terms",
            "--config_file", "config/{{ params.get('env', 'dev') }}.conf",
            "--template", "mondo_terms_template.json",
        ],
        conf={
            "spark.kubernetes.context": "ETL",
            "spark.kubernetes.namespace": "default",
        },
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
            "--index_name", "mondo",
            "--color", "{{ params.color }}",
        ],
        conf={
            "spark.kubernetes.context": "ETL",
            "spark.kubernetes.namespace": "default",
        },
    )
    
    slack_notification = SlackAPIPostOperator(
        task_id="slack",
        slack_conn_id="slack_default",
        channel="#data-pipelines",
        text="Mondo ontology ETL pipeline completed successfully!",
        username="Airflow",
    )
    
    # Define dependencies
    params_validate >> download_mondo_terms >> upload_mondo_to_s3 >> normalized_mondo_terms >> index_mondo_terms >> publish_mondo >> slack_notification