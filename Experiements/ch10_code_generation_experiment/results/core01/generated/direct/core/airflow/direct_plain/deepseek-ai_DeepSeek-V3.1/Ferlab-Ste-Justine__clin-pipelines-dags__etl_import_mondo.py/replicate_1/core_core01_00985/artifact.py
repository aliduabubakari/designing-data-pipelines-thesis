import json
import os
from datetime import datetime
from typing import Any, Dict

import requests
from airflow import DAG
from airflow.decorators import task
from airflow.exceptions import AirflowSkipException
from airflow.models import Variable
from airflow.operators.python import BranchPythonOperator, PythonOperator
from airflow.providers.amazon.aws.hooks.s3 import S3Hook
from airflow.providers.cncf.kubernetes.operators.spark_kubernetes import (
    SparkKubernetesOperator,
)
from airflow.providers.elasticsearch.hooks.elasticsearch import ElasticsearchHook
from airflow.providers.slack.operators.slack_webhook import SlackWebhookOperator


def validate_params(**kwargs) -> str:
    color = kwargs.get("color", "green")
    if color not in ["green", "blue"]:
        raise ValueError("Invalid color parameter. Must be 'green' or 'blue'.")
    return "download_mondo_terms"


def download_mondo_terms(**kwargs) -> str:
    url = "https://github.com/monarch-initiative/mondo/releases/latest/download/mondo.obo"
    response = requests.get(url)
    response.raise_for_status()

    s3_hook = S3Hook(aws_conn_id="aws_default")
    bucket_name = f"cqgc-{Variable.get('env')}-app-datalake"
    key = "raw/landing/mondo/mondo.obo"

    s3_hook.load_bytes(
        response.content, key=key, bucket_name=bucket_name, replace=True
    )

    version = response.headers.get("ETag", datetime.now().isoformat())
    kwargs["ti"].xcom_push(key="mondo_version", value=version)

    return "normalized_mondo_terms"


def check_mondo_version(**kwargs) -> str:
    current_version = kwargs["ti"].xcom_pull(key="mondo_version")
    es_hook = ElasticsearchHook(elasticsearch_conn_id="elasticsearch_default")
    es = es_hook.get_conn()

    try:
        doc = es.get(index="mondo", id="latest_version")
        if doc["_source"]["version"] == current_version:
            return "skip_processing"
    except Exception:
        pass

    return "normalized_mondo_terms"


def skip_processing():
    raise AirflowSkipException("Mondo data is already up-to-date.")


with DAG(
    dag_id="Ferlab-Ste-Justine__clin-pipelines-dags__etl_import_mondo",
    description="ETL pipeline for importing Mondo ontology data",
    schedule_interval=None,
    start_date=datetime(2022, 1, 1),
    catchup=False,
    default_args={"owner": "airflow", "retries": 0},
    tags=["bioinformatics", "clinical-genomics"],
) as dag:

    params_validate = BranchPythonOperator(
        task_id="params_validate",
        python_callable=validate_params,
        op_kwargs={"color": "{{ dag_run.conf.get('color', 'green') }}"},
    )

    download_mondo_terms = PythonOperator(
        task_id="download_mondo_terms", python_callable=download_mondo_terms
    )

    check_version = BranchPythonOperator(
        task_id="check_mondo_version", python_callable=check_mondo_version
    )

    skip_processing = PythonOperator(
        task_id="skip_processing", python_callable=skip_processing
    )

    normalized_mondo_terms = SparkKubernetesOperator(
        task_id="normalized_mondo_terms",
        application_file="spark_normalize_mondo.yaml",
        kubernetes_conn_id="kubernetes_ETL",
        namespace="default",
    )

    index_mondo_terms = SparkKubernetesOperator(
        task_id="index_mondo_terms",
        application_file="spark_index_mondo.yaml",
        kubernetes_conn_id="kubernetes_ETL",
        namespace="default",
    )

    publish_mondo = SparkKubernetesOperator(
        task_id="publish_mondo",
        application_file="spark_publish_mondo.yaml",
        kubernetes_conn_id="kubernetes_ETL",
        namespace="default",
    )

    slack_notification = SlackWebhookOperator(
        task_id="slack",
        slack_webhook_conn_id="slack_webhook_default",
        message="Mondo ETL pipeline completed successfully.",
    )

    (
        params_validate
        >> download_mondo_terms
        >> check_version
        >> [skip_processing, normalized_mondo_terms]
    )
    normalized_mondo_terms >> index_mondo_terms
    index_mondo_terms >> publish_mondo
    publish_mondo >> slack_notification
    skip_processing >> slack_notification