from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.cncf.kubernetes.operators.spark_kubernetes import SparkKubernetesOperator
from airflow.providers.http.operators.http import SimpleHttpOperator
from airflow.providers.slack.operators.slack_webhook import SlackWebhookOperator
from airflow.models import Variable
import requests
import os


default_args = {
    'owner': 'ferlab',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

def validate_params(**context):
    color = context['dag_run'].conf.get('color') if context['dag_run'] and context['dag_run'].conf else None
    if not color:
        raise ValueError("Parameter 'color' is required.")
    return color


def download_mondo_terms(**context):
    env = Variable.get("ENVIRONMENT", default_var="prod")
    bucket_name = f"cqgc-{env}-app-datalake"
    s3_key = f"raw/landing/mondo/mondo.obo"
    
    # Get latest release from GitHub API
    releases_url = "https://api.github.com/repos/monarch-initiative/mondo/releases/latest"
    response = requests.get(releases_url)
    response.raise_for_status()
    release_data = response.json()
    
    # Find OBO asset
    obo_asset = None
    for asset in release_data['assets']:
        if asset['name'] == 'mondo-base.obo':
            obo_asset = asset
            break
    if not obo_asset:
        raise FileNotFoundError("mondo-base.obo not found in latest release assets.")
    
    # Download file
    download_url = obo_asset['browser_download_url']
    obo_response = requests.get(download_url)
    obo_response.raise_for_status()
    
    # Upload to S3 (mocked; in real use, use boto3 or S3Hook)
    # For this example, we simulate by writing to local file and assume S3 upload is handled elsewhere
    os.makedirs("/tmp/mondo", exist_ok=True)
    local_path = "/tmp/mondo/mondo.obo"
    with open(local_path, 'wb') as f:
        f.write(obo_response.content)
    
    # Push version to XCom
    version = release_data['tag_name']
    context['ti'].xcom_push(key='mondo_version', value=version)
    context['ti'].xcom_push(key='mondo_file_path', value=local_path)


with DAG(
    'etl_import_mondo',
    default_args=default_args,
    description='ETL pipeline for importing Mondo ontology data',
    schedule_interval=None,
    start_date=datetime(2022, 1, 1),
    catchup=False,
    tags=['bioinformatics', 'mondo', 'etl'],
) as dag:

    params_validate = PythonOperator(
        task_id='params_validate',
        python_callable=validate_params,
        provide_context=True,
    )

    download_mondo_terms_task = PythonOperator(
        task_id='download_mondo_terms',
        python_callable=download_mondo_terms,
        provide_context=True,
    )

    normalized_mondo_terms = SparkKubernetesOperator(
        task_id='normalized_mondo_terms',
        application_file="spark-normalize-mondo.yaml",  # assumes pre-defined SparkApplication manifest
        do_xcom_push=True,
        params={
            "color": "{{ task_instance.xcom_pull(task_ids='params_validate') }}",
            "mondo_version": "{{ task_instance.xcom_pull(task_ids='download_mondo_terms', key='mondo_version') }}",
            "env": "{{ var.value.get('ENVIRONMENT', 'prod') }}",
        }
    )

    index_mondo_terms = SparkKubernetesOperator(
        task_id='index_mondo_terms',
        application_file="spark-index-mondo.yaml",
        do_xcom_push=True,
        params={
            "mondo_version": "{{ task_instance.xcom_pull(task_ids='download_mondo_terms', key='mondo_version') }}",
            "env": "{{ var.value.get('ENVIRONMENT', 'prod') }}",
        }
    )

    publish_mondo = SparkKubernetesOperator(
        task_id='publish_mondo',
        application_file="spark-publish-mondo.yaml",
        do_xcom_push=True,
        params={
            "color": "{{ task_instance.xcom_pull(task_ids='params_validate') }}",
            "mondo_version": "{{ task_instance.xcom_pull(task_ids='download_mondo_terms', key='mondo_version') }}",
            "env": "{{ var.value.get('ENVIRONMENT', 'prod') }}",
        }
    )

    slack_notification = SlackWebhookOperator(
        task_id='slack',
        slack_webhook_conn_id='slack_conn',
        message="Mondo ETL pipeline completed successfully for color: {{ task_instance.xcom_pull(task_ids='params_validate') }}",
        channel='#bioinformatics-alerts',
    )

    params_validate >> download_mondo_terms_task >> normalized_mondo_terms >> index_mondo_terms >> publish_mondo >> slack_notification