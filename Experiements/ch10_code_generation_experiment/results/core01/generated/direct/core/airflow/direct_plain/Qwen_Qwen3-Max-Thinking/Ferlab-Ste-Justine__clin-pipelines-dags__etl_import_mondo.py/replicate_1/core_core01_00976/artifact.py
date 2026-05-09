from datetime import datetime
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.cncf.kubernetes.operators.spark_kubernetes import SparkKubernetesOperator
from airflow.providers.http.sensors.http import HttpSensor
from airflow.providers.amazon.aws.hooks.s3 import S3Hook
from airflow.providers.slack.hooks.slack_webhook import SlackWebhookHook
import requests
import os


default_args = {
    'owner': 'data-platform',
    'depends_on_past': False,
    'start_date': datetime(2022, 1, 1),
    'retries': 0,
}

def validate_params(**context):
    color = context['dag_run'].conf.get('color')
    if not color:
        raise ValueError("Parameter 'color' is required")
    return color


def download_mondo_terms(**context):
    env = os.getenv('ENV', 'dev')
    bucket_name = f"cqgc-{env}-app-datalake"
    s3_key = f"raw/landing/mondo/mondo.obo"
    
    # Fetch latest release info
    releases_url = "https://api.github.com/repos/monarch-initiative/mondo/releases/latest"
    response = requests.get(releases_url)
    response.raise_for_status()
    release_data = response.json()
    
    # Find OBO asset
    obo_url = None
    for asset in release_data['assets']:
        if asset['name'] == 'mondo-base.obo':
            obo_url = asset['browser_download_url']
            break
    if not obo_url:
        raise FileNotFoundError("mondo-base.obo not found in latest release")
    
    # Download and upload to S3
    obo_content = requests.get(obo_url).content
    s3_hook = S3Hook(aws_conn_id='aws_default')
    s3_hook.load_bytes(
        bytes_data=obo_content,
        key=s3_key,
        bucket_name=bucket_name,
        replace=True
    )
    
    # Save version metadata
    version = release_data['tag_name']
    context['ti'].xcom_push(key='mondo_version', value=version)


def send_slack_notification(**context):
    color = context['dag_run'].conf.get('color', 'default')
    version = context['ti'].xcom_pull(task_ids='download_mondo_terms', key='mondo_version')
    message = f"Mondo ETL pipeline completed successfully!\nVersion: {version}\nColor: {color}"
    slack_hook = SlackWebhookHook(slack_webhook_conn_id='slack_conn')
    slack_hook.send(text=message)


with DAG(
    'etl_import_mondo',
    default_args=default_args,
    description='ETL pipeline for importing Mondo ontology data',
    schedule_interval=None,
    catchup=False,
    tags=['bioinformatics', 'mondo', 'etl']
) as dag:

    params_validate_task = PythonOperator(
        task_id='params_validate',
        python_callable=validate_params,
        provide_context=True
    )

    download_mondo_terms_task = PythonOperator(
        task_id='download_mondo_terms',
        python_callable=download_mondo_terms,
        provide_context=True
    )

    normalized_mondo_terms_task = SparkKubernetesOperator(
        task_id='normalized_mondo_terms',
        application_file='spark-normalize-mondo.yaml',
        do_xcom_push=True,
        params={
            'spark_class': 'bio.ferlab.HPOMain',
            'spark_config': 'config-etl-medium',
            'k8s_context': 'ETL',
            'exclude_root': 'MONDO:0700096'
        }
    )

    index_mondo_terms_task = SparkKubernetesOperator(
        task_id='index_mondo_terms',
        application_file='spark-index-mondo.yaml',
        do_xcom_push=True,
        params={
            'spark_class': 'bio.ferlab.clin.etl.es.Indexer',
            'spark_config': 'config-etl-singleton',
            'index_name': 'mondo',
            'index_type': 'mondo_terms',
            'config_file': f"config/{os.getenv('ENV', 'dev')}.conf"
        }
    )

    publish_mondo_task = SparkKubernetesOperator(
        task_id='publish_mondo',
        application_file='spark-publish-mondo.yaml',
        do_xcom_push=True,
        params={
            'color': '{{ dag_run.conf.color }}'
        }
    )

    slack_task = PythonOperator(
        task_id='slack',
        python_callable=send_slack_notification,
        provide_context=True
    )

    params_validate_task >> download_mondo_terms_task >> normalized_mondo_terms_task >> index_mondo_terms_task >> publish_mondo_task >> slack_task