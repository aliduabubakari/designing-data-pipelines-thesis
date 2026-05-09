import json
import os
from datetime import datetime, timedelta
from typing import Any, Dict

from airflow import DAG
from airflow.exceptions import AirflowSkipException
from airflow.operators.python import PythonOperator
from airflow.providers.cncf.kubernetes.operators.spark_kubernetes import (
    SparkKubernetesOperator,
)
from airflow.providers.http.operators.http import SimpleHttpOperator
from airflow.providers.http.sensors.http import HttpSensor
from airflow.providers.slack.operators.slack_webhook import SlackWebhookOperator
from airflow.providers.amazon.aws.hooks.s3 import S3Hook
from airflow.providers.amazon.aws.operators.s3 import S3CopyObjectOperator
from airflow.providers.elasticsearch.hooks.elasticsearch import ElasticsearchHook
from airflow.models.param import Param

default_args = {
    "owner": "airflow",
    "depends_on_past": False,
    "email_on_failure": False,
    "email_on_retry": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
}

with DAG(
    dag_id="Ferlab-Ste-Justine__clin-pipelines-dags__etl_import_mondo",
    description="ETL pipeline for importing Mondo ontology data",
    schedule_interval=None,
    start_date=datetime(2022, 1, 1),
    catchup=False,
    default_args=default_args,
    params={
        "color": Param("", type="string"),
    },
    tags=["bioinformatics", "clinical-genomics", "etl"],
) as dag:

    def validate_params(**kwargs):
        color = kwargs["params"].get("color", "")
        if not color:
            raise ValueError("Parameter 'color' is required.")
        kwargs["ti"].xcom_push(key="color", value=color)
        return color

    params_validate = PythonOperator(
        task_id="params_validate",
        python_callable=validate_params,
        provide_context=True,
    )

    def get_latest_mondo_release(**kwargs):
        import requests

        releases_url = "https://api.github.com/repos/monarch-initiative/mondo/releases/latest"
        response = requests.get(releases_url)
        response.raise_for_status()
        release_data = response.json()
        version = release_data["tag_name"]
        assets = release_data.get("assets", [])
        download_url = None
        for asset in assets:
            if asset["name"] == "mondo.obo":
                download_url = asset["browser_download_url"]
                break
        if not download_url:
            raise ValueError("mondo.obo asset not found in latest release.")
        kwargs["ti"].xcom_push(key="mondo_version", value=version)
        kwargs["ti"].xcom_push(key="download_url", value=download_url)
        return version

    def download_and_upload_to_s3(**kwargs):
        import requests
        from tempfile import NamedTemporaryFile

        ti = kwargs["ti"]
        download_url = ti.xcom_pull(task_ids="get_latest_mondo_release", key="download_url")
        version = ti.xcom_pull(task_ids="get_latest_mondo_release", key="mondo_version")
        s3_hook = S3Hook(aws_conn_id="aws_default")
        bucket_name = f"cqgc-{os.getenv('ENV', 'dev')}-app-datalake"
        raw_key = f"raw/landing/mondo/mondo_{version}.obo"

        with NamedTemporaryFile(mode="wb", suffix=".obo") as tmp_file:
            response = requests.get(download_url, stream=True)
            response.raise_for_status()
            for chunk in response.iter_content(chunk_size=8192):
                tmp_file.write(chunk)
            tmp_file.flush()
            s3_hook.load_file(
                filename=tmp_file.name,
                key=raw_key,
                bucket_name=bucket_name,
                replace=True,
            )
        ti.xcom_push(key="mondo_s3_key", value=raw_key)
        ti.xcom_push(key="mondo_version", value=version)
        return raw_key

    get_latest_mondo_release_task = PythonOperator(
        task_id="get_latest_mondo_release",
        python_callable=get_latest_mondo_release,
        provide_context=True,
    )

    download_mondo_terms = PythonOperator(
        task_id="download_mondo_terms",
        python_callable=download_and_upload_to_s3,
        provide_context=True,
    )

    normalized_mondo_terms = SparkKubernetesOperator(
        task_id="normalized_mondo_terms",
        application_file="spark-normalize-mondo.yaml",
        kubernetes_conn_id="kubernetes_default",
        namespace="airflow",
        task_completion_timeout=3600,
        do_xcom_push=True,
        params={
            "spark_class": "bio.ferlab.HPOMain",
            "spark_config": "config-etl-medium",
            "exclude_root": "MONDO:0700096",
        },
    )

    index_mondo_terms = SparkKubernetesOperator(
        task_id="index_mondo_terms",
        application_file="spark-index-mondo.yaml",
        kubernetes_conn_id="kubernetes_default",
        namespace="airflow",
        task_completion_timeout=3600,
        do_xcom_push=True,
        params={
            "spark_class": "bio.ferlab.clin.etl.es.Indexer",
            "spark_config": "config-etl-singleton",
            "index_name": "mondo",
            "index_type": "mondo_terms",
            "config_file": f"config/{os.getenv('ENV', 'dev')}.conf",
        },
    )

    publish_mondo = SparkKubernetesOperator(
        task_id="publish_mondo",
        application_file="spark-publish-mondo.yaml",
        kubernetes_conn_id="kubernetes_default",
        namespace="airflow",
        task_completion_timeout=3600,
        do_xcom_push=True,
        params={
            "color": "{{ params.color }}",
        },
    )

    def send_slack_notification(**kwargs):
        ti = kwargs["ti"]
        version = ti.xcom_pull(task_ids="download_mondo_terms", key="mondo_version")
        color = ti.xcom_pull(task_ids="params_validate", key="color")
        message = (
            f":white_check_mark: Mondo ETL pipeline completed successfully.\n"
            f"*Version:* {version}\n"
            f"*Color:* {color}\n"
            f"*Environment:* {os.getenv('ENV', 'dev')}"
        )
        return message

    slack_notification = SlackWebhookOperator(
        task_id="slack",
        slack_webhook_conn_id="slack_webhook_default",
        message="{{ ti.xcom_pull(task_ids='send_slack_notification') }}",
    )

    send_slack_notification_task = PythonOperator(
        task_id="send_slack_notification",
        python_callable=send_slack_notification,
        provide_context=True,
    )

    params_validate >> get_latest_mondo_release_task >> download_mondo_terms
    download_mondo_terms >> normalized_mondo_terms
    normalized_mondo_terms >> index_mondo_terms
    index_mondo_terms >> publish_mondo
    publish_mondo >> send_slack_notification_task >> slack_notification