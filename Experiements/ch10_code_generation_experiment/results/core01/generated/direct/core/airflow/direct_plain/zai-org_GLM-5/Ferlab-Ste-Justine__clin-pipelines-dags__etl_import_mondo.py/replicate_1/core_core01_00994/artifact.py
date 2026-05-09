"""
ETL pipeline for importing Mondo ontology data.

Downloads Mondo OBO file, normalizes terms using Spark,
indexes to Elasticsearch, publishes results, and sends notification.
"""

from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.apache.spark.operators.spark_submit import SparkSubmitOperator
import requests
import logging
import os
import boto3

# Environment configuration
ENVIRONMENT = os.environ.get('ENVIRONMENT', 'dev')
BUCKET_NAME = f"cqgc-{ENVIRONMENT}-app-datalake"

default_args = {
    'owner': 'ferlab-ste-justine',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}


def validate_params(**context):
    """Validate pipeline parameters."""
    color = context['params'].get('color', 'blue')
    logging.info(f"Validating parameters with color: {color}")
    
    valid_colors = ['blue', 'green', 'red']
    if color not in valid_colors:
        logging.warning(f"Color '{color}' is not in standard values: {valid_colors}")
    
    context['ti'].xcom_push(key='color', value=color)
    return color


def download_mondo_terms(**context):
    """Download Mondo OBO file from GitHub releases and upload to S3."""
    environment = os.environ.get('ENVIRONMENT', 'dev')
    bucket_name = f"cqgc-{environment}-app-datalake"
    
    api_url = "https://api.github.com/repos/monarch-initiative/mondo/releases/latest"
    
    try:
        response = requests.get(api_url, timeout=30)
        response.raise_for_status()
        release_data = response.json()
        version = release_data.get('tag_name', 'latest')
    except Exception as e:
        logging.warning(f"Failed to get release info from GitHub API: {e}")
        version = 'latest'
    
    obo_download_url = f"https://github.com/monarch-initiative/mondo/releases/download/{version}/mondo.obo"
    logging.info(f"Downloading Mondo OBO from: {obo_download_url}")
    
    obo_response = requests.get(obo_download_url, timeout=300)
    obo_response.raise_for_status()
    
    temp_file = '/tmp/mondo.obo'
    with open(temp_file, 'wb') as f:
        f.write(obo_response.content)
    
    s3_key = "raw/landing/mondo/mondo.obo"
    s3_client = boto3.client('s3')
    s3_client.upload_file(temp_file, bucket_name, s3_key)
    
    context['ti'].xcom_push(key='mondo_obo_version', value=version)
    logging.info(f"Downloaded Mondo OBO version {version} and uploaded to s3://{bucket_name}/{s3_key}")
    
    os.remove(temp_file)
    return version


def send_slack_notification(**context):
    """Send completion notification to Slack."""
    from airflow.providers.slack.hooks.slack_webhook import SlackWebhookHook
    
    execution_date = context['execution_date']
    run_id = context['run_id']
    mondo_version = context['ti'].xcom_pull(
        task_ids='download_mondo_terms',
        key='mondo_obo_version'
    ) or 'unknown'
    
    message = f""":white_check_mark: *Mondo ETL Pipeline Completed Successfully*
*Pipeline:* etl_import_mondo
*Execution Date:* {execution_date}
*Run ID:* {run_id}
*Mondo Version:* {mondo_version}
"""
    
    slack_hook = SlackWebhookHook(
        slack_webhook_conn_id='slack_webhook',
        message=message
    )
    slack_hook.execute()
    
    logging.info("Slack notification sent successfully")
    return message


with DAG(
    dag_id='etl_import_mondo',
    default_args=default_args,
    description='ETL pipeline for importing Mondo ontology data - downloads Mondo OBO file, normalizes terms using Spark, indexes to Elasticsearch, publishes results, and sends notification',
    schedule_interval=None,
    start_date=datetime(2022, 1, 1),
    catchup=False,
    params={'color': 'blue'},
    tags=['bioinformatics', 'clinical-genomics', 'etl', 'mondo'],
) as dag:
    
    params_validate = PythonOperator(
        task_id='params_validate',
        python_callable=validate_params,
    )
    
    download_mondo_terms = PythonOperator(
        task_id='download_mondo_terms',
        python_callable=download_mondo_terms,
    )
    
    normalized_mondo_terms = SparkSubmitOperator(
        task_id='normalized_mondo_terms',
        application=f's3://{BUCKET_NAME}/jars/etl.jar',
        java_class='bio.ferlab.HPOMain',
        conf={
            'spark.kubernetes.context': 'ETL',
            'spark.executor.memory': '4g',
            'spark.driver.memory': '2g',
        },
        application_args=[
            '--input', f's3://{BUCKET_NAME}/raw/landing/mondo/mondo.obo',
            '--output', f's3://{BUCKET_NAME}/public/mondo_terms',
            '--exclude-root', 'MONDO:0700096',
            '--version', '{{ ti.xcom_pull(task_ids="download_mondo_terms", key="mondo_obo_version") }}',
        ],
        conn_id='spark_default',
    )
    
    index_mondo_terms = SparkSubmitOperator(
        task_id='index_mondo_terms',
        application=f's3://{BUCKET_NAME}/jars/etl.jar',
        java_class='bio.ferlab.clin.etl.es.Indexer',
        conf={
            'spark.kubernetes.context': 'ETL',
            'spark.executor.memory': '2g',
            'spark.driver.memory': '1g',
        },
        application_args=[
            '--index-name', 'mondo',
            '--index-type', 'mondo_terms',
            '--config', f'config/{ENVIRONMENT}.conf',
            '--input', f's3://{BUCKET_NAME}/public/mondo_terms',
            '--version', '{{ ti.xcom_pull(task_ids="download_mondo_terms", key="mondo_obo_version") }}',
        ],
        conn_id='spark_default',
    )
    
    publish_mondo = SparkSubmitOperator(
        task_id='publish_mondo',
        application=f's3://{BUCKET_NAME}/jars/etl.jar',
        java_class='bio.ferlab.clin.etl.Publisher',
        conf={
            'spark.kubernetes.context': 'ETL',
        },
        application_args=[
            '--color', '{{ params.color }}',
            '--index', 'mondo',
            '--version', '{{ ti.xcom_pull(task_ids="download_mondo_terms", key="mondo_obo_version") }}',
        ],
        conn_id='spark_default',
    )
    
    slack = PythonOperator(
        task_id='slack',
        python_callable=send_slack_notification,
    )
    
    # Define dependencies (linear topology)
    params_validate >> download_mondo_terms >> normalized_mondo_terms >> index_mondo_terms >> publish_mondo >> slack