"""
ETL pipeline for importing Mondo ontology data.

Pipeline ID: Ferlab-Ste-Justine__clin-pipelines-dags__etl_import_mondo.py
Downloads Mondo OBO file, normalizes terms using Spark, indexes to Elasticsearch,
publishes results, and sends notification.
"""

from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.slack.operators.slack_webhook import SlackWebhookOperator
from airflow.models import Param
from airflow.utils.task_group import TaskGroup
import requests
import boto3
import os
import json

# Default arguments for the DAG
default_args = {
    'owner': 'ferlab-ste-justine',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 2,
    'retry_delay': timedelta(minutes=5),
}

# Environment configuration
ENV = os.getenv('ENVIRONMENT', 'dev')


def validate_params(**context):
    """Validate pipeline parameters."""
    params = context.get('params', {})
    color = params.get('color', 'blue')
    
    valid_colors = ['blue', 'green', 'red', 'yellow', 'prod']
    if color not in valid_colors:
        raise ValueError(f"Invalid color '{color}'. Must be one of: {valid_colors}")
    
    context['ti'].xcom_push(key='color', value=color)
    print(f"Parameters validated. Color: {color}")
    return color


def download_mondo_terms(**context):
    """Download Mondo OBO file from GitHub releases and upload to S3."""
    ti = context['ti']
    
    # GitHub releases URL for Mondo
    github_api_url = 'https://api.github.com/repos/monarch-initiative/mondo/releases/latest'
    
    # Get latest release info
    response = requests.get(github_api_url, timeout=60)
    response.raise_for_status()
    release_info = response.json()
    
    version = release_info.get('tag_name', 'latest')
    download_url = None
    
    # Find the OBO file in the release assets
    for asset in release_info.get('assets', []):
        if asset['name'].endswith('.obo'):
            download_url = asset['browser_download_url']
            break
    
    if not download_url:
        # Fallback to direct download
        download_url = f'https://github.com/monarch-initiative/mondo/releases/download/{version}/mondo.obo'
    
    # Download the OBO file
    print(f"Downloading Mondo OBO from: {download_url}")
    obo_response = requests.get(download_url, timeout=300)
    obo_response.raise_for_status()
    
    # Save to temporary file
    temp_file = '/tmp/mondo.obo'
    with open(temp_file, 'wb') as f:
        f.write(obo_response.content)
    
    # Upload to S3
    bucket_name = f'cqgc-{ENV}-app-datalake'
    s3_key = 'raw/landing/mondo/mondo.obo'
    
    s3_client = boto3.client('s3')
    s3_client.upload_file(temp_file, bucket_name, s3_key)
    print(f"Uploaded Mondo OBO to s3://{bucket_name}/{s3_key}")
    
    # Push version to XCom for downstream tasks
    ti.xcom_push(key='mondo_version', value=version)
    ti.xcom_push(key='s3_path', value=f's3://{bucket_name}/{s3_key}')
    
    # Clean up temp file
    os.remove(temp_file)
    
    return version


def run_spark_job(spark_class, spark_config, app_args, **context):
    """
    Generic function to submit Spark job on Kubernetes.
    In production, this would use SparkKubernetesOperator or similar.
    """
    ti = context['ti']
    mondo_version = ti.xcom_pull(key='mondo_version', task_ids='download_mondo_terms')
    color = ti.xcom_pull(key='color', task_ids='params_validate') or 'blue'
    
    print(f"Running Spark job: {spark_class}")
    print(f"Spark config: {spark_config}")
    print(f"Mondo version: {mondo_version}")
    print(f"Color: {color}")
    print(f"App args: {app_args}")
    
    # In production, this would submit to Spark on Kubernetes
    # For now, simulate successful completion
    return f"Spark job {spark_class} completed successfully"


def normalized_mondo_terms(**context):
    """Normalize Mondo terms using Spark processing."""
    ti = context['ti']
    mondo_version = ti.xcom_pull(key='mondo_version', task_ids='download_mondo_terms')
    
    spark_class = 'bio.ferlab.HPOMain'
    spark_config = 'config-etl-medium'
    k8s_context = 'ETL'
    exclude_root = 'MONDO:0700096'
    
    app_args = [
        '--input', f's3://cqgc-{ENV}-app-datalake/raw/landing/mondo/mondo.obo',
        '--output', f's3://cqgc-{ENV}-app-datalake/public/mondo_terms',
        '--version', mondo_version,
        '--exclude-root', exclude_root,
        '--k8s-context', k8s_context,
    ]
    
    return run_spark_job(
        spark_class=spark_class,
        spark_config=spark_config,
        app_args=app_args,
        **context
    )


def index_mondo_terms(**context):
    """Index normalized Mondo terms to Elasticsearch."""
    ti = context['ti']
    mondo_version = ti.xcom_pull(key='mondo_version', task_ids='download_mondo_terms')
    
    spark_class = 'bio.ferlab.clin.etl.es.Indexer'
    spark_config = 'config-etl-singleton'
    index_name = 'mondo'
    index_type = 'mondo_terms'
    config_file = f'config/{ENV}.conf'
    
    app_args = [
        '--input', f's3://cqgc-{ENV}-app-datalake/public/mondo_terms',
        '--index-name', index_name,
        '--index-type', index_type,
        '--version', mondo_version,
        '--config-file', config_file,
        '--template', 'mondo_terms_template.json',
    ]
    
    result = run_spark_job(
        spark_class=spark_class,
        spark_config=spark_config,
        app_args=app_args,
        **context
    )
    
    ti.xcom_push(key='index_name', value=index_name)
    return result


def publish_mondo(**context):
    """Publish indexed Mondo data."""
    ti = context['ti']
    mondo_version = ti.xcom_pull(key='mondo_version', task_ids='download_mondo_terms')
    color = ti.xcom_pull(key='color', task_ids='params_validate') or 'blue'
    index_name = ti.xcom_pull(key='index_name', task_ids='index_mondo_terms')
    
    spark_class = 'bio.ferlab.clin.etl.es.Publisher'
    spark_config = 'config-etl-singleton'
    
    app_args = [
        '--index-name', index_name,
        '--version', mondo_version,
        '--color', color,
        '--config-file', f'config/{ENV}.conf',
    ]
    
    result = run_spark_job(
        spark_class=spark_class,
        spark_config=spark_config,
        app_args=app_args,
        **context
    )
    
    ti.xcom_push(key='published', value=True)
    return result


def get_slack_message(**context):
    """Generate Slack notification message."""
    ti = context['ti']
    mondo_version = ti.xcom_pull(key='mondo_version', task_ids='download_mondo_terms') or 'unknown'
    color = ti.xcom_pull(key='color', task_ids='params_validate') or 'blue'
    
    message = f"""
:white_check_mark: *Mondo ETL Pipeline Completed Successfully*

*Pipeline:* etl_import_mondo
*Environment:* {ENV}
*Color:* {color}
*Mondo Version:* {mondo_version}
*Execution Date:* {context['execution_date']}
"""
    return message


# DAG definition
with DAG(
    dag_id='etl_import_mondo',
    default_args=default_args,
    description='ETL pipeline for importing Mondo ontology data',
    schedule_interval=None,
    start_date=datetime(2022, 1, 1),
    catchup=False,
    tags=['bioinformatics', 'clinical-genomics', 'etl', 'mondo'],
    params={
        'color': Param(
            default='blue',
            type='string',
            enum=['blue', 'green', 'red', 'yellow', 'prod'],
            description='Deployment color parameter'
        ),
    },
) as dag:
    
    # Task 1: Validate parameters
    params_validate = PythonOperator(
        task_id='params_validate',
        python_callable=validate_params,
    )
    
    # Task 2: Download Mondo terms
    download_mondo_terms_task = PythonOperator(
        task_id='download_mondo_terms',
        python_callable=download_mondo_terms,
    )
    
    # Task 3: Normalize Mondo terms using Spark
    normalized_mondo_terms_task = PythonOperator(
        task_id='normalized_mondo_terms',
        python_callable=normalized_mondo_terms,
    )
    
    # Task 4: Index Mondo terms to Elasticsearch
    index_mondo_terms_task = PythonOperator(
        task_id='index_mondo_terms',
        python_callable=index_mondo_terms,
    )
    
    # Task 5: Publish Mondo data
    publish_mondo_task = PythonOperator(
        task_id='publish_mondo',
        python_callable=publish_mondo,
    )
    
    # Task 6: Send Slack notification
    slack_notification = SlackWebhookOperator(
        task_id='slack',
        http_conn_id='slack_webhook',
        message=get_slack_message(**{'execution_date': '{{ execution_date }}'}),
        trigger_rule='all_success',
    )
    
    # Define task dependencies (linear topology)
    params_validate >> download_mondo_terms_task >> normalized_mondo_terms_task >> index_mondo_terms_task >> publish_mondo_task >> slack_notification