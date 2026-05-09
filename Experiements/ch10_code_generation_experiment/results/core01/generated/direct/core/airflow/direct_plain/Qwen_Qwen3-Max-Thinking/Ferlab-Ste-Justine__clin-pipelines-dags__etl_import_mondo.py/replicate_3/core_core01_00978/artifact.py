from datetime import datetime
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.cncf.kubernetes.operators.spark_kubernetes import SparkKubernetesOperator
from airflow.providers.http.operators.http import SimpleHttpOperator
from airflow.providers.slack.operators.slack import SlackAPIPostOperator
from airflow.models import Variable
import requests
import os


default_args = {
    'owner': 'ferlab',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 0,
}

def validate_params(**context):
    color = context['dag_run'].conf.get('color') if context['dag_run'] and context['dag_run'].conf else None
    if not color:
        raise ValueError("Parameter 'color' is required")
    return color


def download_mondo_terms(**context):
    env = Variable.get("env", default_var="dev")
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
        raise FileNotFoundError("mondo-base.obo not found in latest release")
    
    # Download file
    download_url = obo_asset['browser_download_url']
    file_response = requests.get(download_url)
    file_response.raise_for_status()
    
    # Save locally then upload to S3 (mocked here - in real scenario use S3Hook)
    local_path = "/tmp/mondo.obo"
    with open(local_path, 'wb') as f:
        f.write(file_response.content)
    
    # In real implementation, upload to S3 using S3Hook
    # For this example, we just record version
    version = release_data['tag_name']
    context['ti'].xcom_push(key='mondo_version', value=version)
    context['ti'].xcom_push(key='mondo_file_path', value=s3_key)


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
    )

    download_mondo_terms_task = PythonOperator(
        task_id='download_mondo_terms',
        python_callable=download_mondo_terms,
    )

    normalized_mondo_terms = SparkKubernetesOperator(
        task_id='normalized_mondo_terms',
        application_file='spark-normalize-mondo.yaml',
        do_xcom_push=True,
        params={
            'spark_class': 'bio.ferlab.HPOMain',
            'spark_config': 'config-etl-medium',
            'k8s_context': 'ETL',
            'exclude_root': 'MONDO:0700096',
        }
    )

    index_mondo_terms = SparkKubernetesOperator(
        task_id='index_mondo_terms',
        application_file='spark-index-mondo.yaml',
        do_xcom_push=True,
        params={
            'spark_class': 'bio.ferlab.clin.etl.es.Indexer',
            'spark_config': 'config-etl-singleton',
            'index_name': 'mondo',
            'index_type': 'mondo_terms',
        }
    )

    publish_mondo = SparkKubernetesOperator(
        task_id='publish_mondo',
        application_file='spark-publish-mondo.yaml',
        do_xcom_push=True,
    )

    slack_notification = SlackAPIPostOperator(
        task_id='slack',
        channel='#bioinformatics-alerts',
        text='Mondo ETL pipeline completed successfully',
        slack_conn_id='slack_conn',
    )

    # Set dependencies
    params_validate >> download_mondo_terms_task >> normalized_mondo_terms >> index_mondo_terms >> publish_mondo >> slack_notification