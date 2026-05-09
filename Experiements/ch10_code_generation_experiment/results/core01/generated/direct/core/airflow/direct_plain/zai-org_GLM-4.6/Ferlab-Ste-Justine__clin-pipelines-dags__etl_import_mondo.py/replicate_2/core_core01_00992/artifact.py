from __future__ import annotations

import json
import os
from datetime import datetime
from typing import Any

import requests
from airflow.models.dag import DAG
from airflow.models.param import Param
from airflow.operators.python import PythonOperator
from airflow.providers.amazon.aws.operators.s3 import S3CreateObjectOperator
from airflow.providers.amazon.aws.sensors.s3 import S3KeySensor
from airflow.providers.elasticsearch.hooks.elasticsearch import ElasticsearchHook
from airflow.providers.slack.operators.slack import SlackAPIPostOperator
from airflow.providers.spark.operators.spark_submit import SparkSubmitOperator

default_args = {
    "owner": "airflow",
    "depends_on_past": False,
    "start_date": datetime(2022, 1, 1),
    "retries": 0,
    "catchup": False,
}

ENV = os.getenv("ENVIRONMENT", "dev")
SLACK_WEBHOOK = os.getenv("SLACK_WEBHOOK_URL", "")
S3_BUCKET = f"cqgc-{ENV}-app-datalake"


def validate_params(**kwargs: Any) -> str:
    """Validate pipeline parameters."""
    params = kwargs["params"]
    color = params.get("color", "blue")
    if not color:
        raise ValueError("Color parameter is required")
    return color


def download_mondo_terms(**kwargs: Any) -> dict[str, str]:
    """Download Mondo OBO file from GitHub releases."""
    # Get latest release from GitHub API
    api_url = "https://api.github.com/repos/monarch-initiative/mondo/releases/latest"
    response = requests.get(api_url)
    response.raise_for_status()
    release_data = response.json()
    
    # Find OBO file in assets
    obo_url = None
    version = release_data["tag_name"]
    for asset in release_data["assets"]:
        if asset["name"].endswith(".obo"):
            obo_url = asset["browser_download_url"]
            break
    
    if not obo_url:
        raise ValueError("No OBO file found in latest release")
    
    # Download the file
    obo_response = requests.get(obo_url)
    obo_response.raise_for_status()
    obo_content = obo_response.text
    
    # Push to XCom for S3 upload
    kwargs["ti"].xcom_push(key="mondo_obo_content", value=obo_content)
    kwargs["ti"].xcom_push(key="mondo_version", value=version)
    
    return {"version": version, "file_name": "mondo.obo"}


def upload_mondo_to_s3(**kwargs: Any) -> None:
    """Upload downloaded Mondo OBO file to S3."""
    ti = kwargs["ti"]
    obo_content = ti.xcom_pull(task_ids="download_mondo_terms", key="mondo_obo_content")
    version = ti.xcom_pull(task_ids="download_mondo_terms", key="mondo_version")
    
    # Create S3 path
    s3_key = f"raw/landing/mondo/mondo_{version}.obo"
    
    # Push S3 key to XCom for next task
    ti.xcom_push(key="s3_key", value=s3_key)
    ti.xcom_push(key="version", value=version)


def check_mondo_exists(**kwargs: Any) -> str:
    """Check if Mondo data is already up-to-date."""
    ti = kwargs["ti"]
    version = ti.xcom_pull(task_ids="download_mondo_terms", key="mondo_version")
    
    # Check if processed data already exists
    es_hook = ElasticsearchHook(elasticsearch_conn_id="elasticsearch_default")
    
    try:
        # Check if index exists and has the latest version
        if es_hook.index_exists("mondo"):
            # Get version metadata from index
            result = es_hook.get(index="mondo", id="_metadata")
            if result and result["_source"].get("version") == version:
                return "skip_processing"
    except Exception:
        pass
    
    return "process_data"


with DAG(
    dag_id="etl_import_mondo",
    default_args=default_args,
    schedule_interval=None,
    catchup=False,
    params={
        "color": Param("blue", type="string", description="Color parameter for processing"),
    },
    tags=["bioinformatics", "etl", "mondo"],
) as dag:
    
    params_validate = PythonOperator(
        task_id="params_validate",
        python_callable=validate_params,
    )
    
    download_mondo_terms = PythonOperator(
        task_id="download_mondo_terms",
        python_callable=download_mondo_terms,
    )
    
    upload_mondo_s3 = PythonOperator(
        task_id="upload_mondo_s3",
        python_callable=upload_mondo_to_s3,
    )
    
    # Wait for S3 upload to complete
    wait_for_mondo_s3 = S3KeySensor(
        task_id="wait_for_mondo_s3",
        bucket_key=S3CreateObjectOperator.s3_key_from_xcom(task_id="upload_mondo_s3"),
        bucket_name=S3_BUCKET,
        aws_conn_id="aws_default",
        mode="reschedule",
        timeout=300,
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
        application_args=[
            "--input", f"s3://{S3_BUCKET}/raw/landing/mondo/",
            "--output", f"s3://{S3_BUCKET}/public/mondo_terms",
            "--exclude-root", "MONDO:0700096",
        ],
        conf={
            "spark.kubernetes.context": "ETL",
            "spark.kubernetes.namespace": "default",
            "spark.kubernetes.container.image": "spark:latest",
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
        application_args=[
            "--input", f"s3://{S3_BUCKET}/public/mondo_terms",
            "--index-name", "mondo",
            "--index-type", "mondo_terms",
            "--config-file", f"config/{ENV}.conf",
            "--template", "mondo_terms_template.json",
        ],
        conf={
            "spark.kubernetes.context": "ETL",
            "spark.kubernetes.namespace": "default",
            "spark.kubernetes.container.image": "spark:latest",
        },
    )
    
    publish_mondo = SparkSubmitOperator(
        task_id="publish_mondo",
        application="",
        conn_id="spark_default",
        java_class="bio.ferlab.clin.etl.es.Publisher",
        driver_memory="2g",
        executor_memory="2g",
        executor_cores="1",
        num_executors="1",
        application_args=[
            "--index-name", "mondo",
            "--color", "{{ params.color }}",
        ],
        conf={
            "spark.kubernetes.context": "ETL",
            "spark.kubernetes.namespace": "default",
            "spark.kubernetes.container.image": "spark:latest",
        },
    )
    
    slack_notification = SlackAPIPostOperator(
        task_id="slack",
        slack_conn_id="slack_default",
        text=f"""
        :white_check_mark: Mondo ETL Pipeline Completed Successfully!
        
        Environment: {ENV}
        Version: {{{{ ti.xcom_pull(task_ids='download_mondo_terms', key='mondo_version') }}}}
        Color: {{{{ params.color }}}}
        
        Pipeline: etl_import_mondo
        Execution Date: {{{{ ds }}}}
        """,
        channel="#data-pipelines",
    )
    
    # Define task dependencies
    params_validate >> download_mondo_terms >> upload_mondo_s3 >> wait_for_mondo_s3
    wait_for_mondo_s3 >> normalized_mondo_terms >> index_mondo_terms >> publish_mondo >> slack_notification