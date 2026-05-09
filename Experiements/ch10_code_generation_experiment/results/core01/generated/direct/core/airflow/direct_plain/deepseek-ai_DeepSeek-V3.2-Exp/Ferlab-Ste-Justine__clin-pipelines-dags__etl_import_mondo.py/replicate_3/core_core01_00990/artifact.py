import json
import os
from datetime import datetime, timedelta
from typing import Any, Dict

from airflow import DAG
from airflow.exceptions import AirflowSkipException
from airflow.operators.python import PythonOperator, BranchPythonOperator
from airflow.providers.amazon.aws.hooks.s3 import S3Hook
from airflow.providers.amazon.aws.operators.s3 import S3CopyObjectOperator
from airflow.providers.cncf.kubernetes.operators.spark_kubernetes import SparkKubernetesOperator
from airflow.providers.cncf.kubernetes.sensors.spark_kubernetes import SparkKubernetesSensor
from airflow.providers.http.operators.http import SimpleHttpOperator
from airflow.providers.http.sensors.http import HttpSensor
from airflow.providers.slack.operators.slack_webhook import SlackWebhookOperator
from airflow.providers.elasticsearch.hooks.elasticsearch import ElasticsearchHook
from airflow.models.param import Param
from airflow.utils.trigger_rule import TriggerRule

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

def validate_params(**kwargs):
    color = kwargs['dag_run'].conf.get('color', '')
    if color not in ['blue', 'green']:
        raise ValueError(f"Invalid color parameter: {color}. Must be 'blue' or 'green'.")
    return color

def download_mondo_terms(**kwargs):
    import requests
    from urllib.parse import urljoin

    ti = kwargs['ti']
    # Fetch latest release info from GitHub API
    releases_url = "https://api.github.com/repos/monarch-initiative/mondo/releases/latest"
    response = requests.get(releases_url)
    response.raise_for_status()
    release_data = response.json()
    assets = release_data.get('assets', [])
    obo_asset = None
    for asset in assets:
        if asset['name'].endswith('.obo'):
            obo_asset = asset
            break
    if not obo_asset:
        raise ValueError("No OBO file found in latest release.")
    download_url = obo_asset['browser_download_url']
    # Download the OBO file
    obo_response = requests.get(download_url)
    obo_response.raise_for_status()
    obo_content = obo_response.content
    # Upload to S3
    s3_hook = S3Hook(aws_conn_id='aws_default')
    bucket_name = f"cqgc-{os.getenv('ENV', 'dev')}-app-datalake"
    key = "raw/landing/mondo/mondo.obo"
    s3_hook.load_bytes(obo_content, key=key, bucket_name=bucket_name, replace=True)
    # Push version metadata to XCom
    version = release_data['tag_name']
    ti.xcom_push(key='mondo_version', value=version)
    return version

def check_version_and_skip(**kwargs):
    ti = kwargs['ti']
    version = ti.xcom_pull(task_ids='download_mondo_terms', key='mondo_version')
    # Check if this version is already processed (simplified check)
    es_hook = ElasticsearchHook(elasticsearch_conn_id='elasticsearch_default')
    es = es_hook.get_conn()
    index_name = 'mondo'
    if es.indices.exists(index=index_name):
        # In a real scenario, you might query for the version metadata stored in ES
        # For simplicity, we assume if index exists we skip (adjust as needed)
        # To implement proper version check, store version in ES and compare.
        raise AirflowSkipException(f"Index {index_name} already exists. Skipping processing.")
    return 'normalized_mondo_terms'

with DAG(
    dag_id='Ferlab-Ste-Justine__clin-pipelines-dags__etl_import_mondo',
    default_args=default_args,
    description='ETL pipeline for importing Mondo ontology data',
    schedule_interval=None,
    start_date=datetime(2022, 1, 1),
    catchup=False,
    params={
        'color': Param('blue', type='string', enum=['blue', 'green']),
    },
    tags=['bioinformatics', 'clinical_genomics'],
) as dag:

    params_validate_task = PythonOperator(
        task_id='params_validate',
        python_callable=validate_params,
        provide_context=True,
    )

    download_mondo_terms_task = PythonOperator(
        task_id='download_mondo_terms',
        python_callable=download_mondo_terms,
        provide_context=True,
    )

    version_check_task = BranchPythonOperator(
        task_id='version_check',
        python_callable=check_version_and_skip,
        provide_context=True,
    )

    normalized_mondo_terms_task = SparkKubernetesOperator(
        task_id='normalized_mondo_terms',
        application_file='spark-normalize-mondo.yaml',
        kubernetes_conn_id='kubernetes_default',
        namespace='airflow',
        do_xcom_push=True,
        params={
            'spark_class': 'bio.ferlab.HPOMain',
            'spark_config': 'config-etl-medium',
            'k8s_context': 'ETL',
            'exclude_root': 'MONDO:0700096',
        },
    )

    index_mondo_terms_task = SparkKubernetesOperator(
        task_id='index_mondo_terms',
        application_file='spark-index-mondo.yaml',
        kubernetes_conn_id='kubernetes_default',
        namespace='airflow',
        do_xcom_push=True,
        params={
            'spark_class': 'bio.ferlab.clin.etl.es.Indexer',
            'spark_config': 'config-etl-singleton',
            'index_name': 'mondo',
            'index_type': 'mondo_terms',
            'config_file': f"config/{os.getenv('ENV', 'dev')}.conf",
        },
    )

    publish_mondo_task = SparkKubernetesOperator(
        task_id='publish_mondo',
        application_file='spark-publish-mondo.yaml',
        kubernetes_conn_id='kubernetes_default',
        namespace='airflow',
        do_xcom_push=True,
        params={
            'color': '{{ dag_run.conf.get("color", "blue") }}',
        },
    )

    slack_task = SlackWebhookOperator(
        task_id='slack',
        slack_webhook_conn_id='slack_default',
        message='Mondo ETL pipeline completed successfully.',
        trigger_rule=TriggerRule.ALL_SUCCESS,
    )

    skip_notification_task = SlackWebhookOperator(
        task_id='skip_notification',
        slack_webhook_conn_id='slack_default',
        message='Mondo ETL pipeline skipped (data already up-to-date).',
        trigger_rule=TriggerRule.ALL_DONE,
    )

    params_validate_task >> download_mondo_terms_task >> version_check_task
    version_check_task >> normalized_mondo_terms_task >> index_mondo_terms_task >> publish_mondo_task >> slack_task
    version_check_task >> skip_notification_task