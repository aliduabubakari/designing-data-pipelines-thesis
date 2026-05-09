from datetime import datetime
from airflow import DAG
from airflow.operators.python import PythonOperator, BranchPythonOperator
from airflow.operators.dummy import DummyOperator
from airflow.providers.http.operators.http import SimpleHttpOperator
from airflow.providers.amazon.aws.transfers.local_to_s3 import LocalFilesystemToS3Operator
from airflow.providers.cncf.kubernetes.operators.spark_kubernetes import SparkKubernetesOperator
from airflow.providers.elasticsearch.operators.elasticsearch import ElasticsearchOperator
from airflow.providers.slack.operators.slack_webhook import SlackWebhookOperator
from airflow.models import Variable
import requests
import json

default_args = {
    'owner': 'airflow',
    'start_date': datetime(2022, 1, 1),
    'depends_on_past': False,
    'retries': 1,
}

def validate_params(**kwargs):
    color = kwargs.get('params', {}).get('color')
    if color not in ['blue', 'green']:
        raise ValueError("Parameter 'color' must be either 'blue' or 'green'")
    return color

def download_mondo_terms(**kwargs):
    ti = kwargs['ti']
    url = "https://github.com/monarch-initiative/mondo/releases/latest/download/mondo.obo"
    response = requests.get(url)
    response.raise_for_status()
    version = response.headers.get('ETag', '').strip('"')
    with open('/tmp/mondo.obo', 'wb') as f:
        f.write(response.content)
    ti.xcom_push(key='mondo_version', value=version)
    return version

def check_version(**kwargs):
    ti = kwargs['ti']
    current_version = ti.xcom_pull(task_ids='download_mondo_terms', key='mondo_version')
    # Placeholder: Compare with existing version in metadata store
    # For now, assume we always process
    return 'normalized_mondo_terms'

def send_slack_notification(**kwargs):
    slack_webhook = Variable.get("slack_webhook")
    message = "Mondo ETL pipeline completed successfully."
    SlackWebhookOperator(
        task_id='slack_notification',
        webhook_token=slack_webhook,
        message=message,
        dag=kwargs['dag']
    ).execute(kwargs)

with DAG(
    'etl_import_mondo',
    default_args=default_args,
    schedule_interval=None,
    catchup=False,
    params={'color': 'blue'},
) as dag:

    params_validate = PythonOperator(
        task_id='params_validate',
        python_callable=validate_params,
        provide_context=True,
    )

    download_mondo_terms = PythonOperator(
        task_id='download_mondo_terms',
        python_callable=download_mondo_terms,
        provide_context=True,
    )

    version_check = BranchPythonOperator(
        task_id='version_check',
        python_callable=check_version,
        provide_context=True,
    )

    skip_processing = DummyOperator(task_id='skip_processing')

    upload_to_s3 = LocalFilesystemToS3Operator(
        task_id='upload_to_s3',
        filename='/tmp/mondo.obo',
        dest_key='raw/landing/mondo/mondo.obo',
        dest_bucket='cqgc-{{ var.value.env }}-app-datalake',
        replace=True,
    )

    normalized_mondo_terms = SparkKubernetesOperator(
        task_id='normalized_mondo_terms',
        namespace='airflow',
        application_file='spark_normalize_mondo.yaml',
        kubernetes_conn_id='kubernetes_default',
        do_xcom_push=True,
    )

    index_mondo_terms = SparkKubernetesOperator(
        task_id='index_mondo_terms',
        namespace='airflow',
        application_file='spark_index_mondo.yaml',
        kubernetes_conn_id='kubernetes_default',
        do_xcom_push=True,
    )

    publish_mondo = SparkKubernetesOperator(
        task_id='publish_mondo',
        namespace='airflow',
        application_file='spark_publish_mondo.yaml',
        kubernetes_conn_id='kubernetes_default',
        do_xcom_push=True,
    )

    slack = PythonOperator(
        task_id='slack',
        python_callable=send_slack_notification,
        provide_context=True,
    )

    params_validate >> download_mondo_terms
    download_mondo_terms >> version_check
    version_check >> [upload_to_s3, skip_processing]
    upload_to_s3 >> normalized_mondo_terms
    normalized_mondo_terms >> index_mondo_terms
    index_mondo_terms >> publish_mondo
    publish_mondo >> slack
    skip_processing >> slack