"""
ETL pipeline for importing Mondo ontology data.
Pipeline ID: Ferlab-Ste-Justine__clin-pipelines-dags__etl_import_mondo.py
"""

from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.apache.spark.operators.spark_submit import SparkSubmitOperator
from airflow.providers.slack.operators.slack_webhook import SlackWebhookOperator
from airflow.models import Variable
from airflow.utils.dates import days_ago
import requests
import boto3
import re
import os

# Default arguments for the DAG
default_args = {
    'owner': 'ferlab-ste-justine',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

# Environment configuration
ENV = Variable.get('environment', default_var='dev')


def validate_params(**context):
    """
    Validate pipeline parameters.
    Validates the color parameter for environment-specific processing.
    """
    color = context['params'].get('color', 'blue')
    valid_colors = ['blue', 'green', 'prod']
    
    if color not in valid_colors:
        raise ValueError(f"Invalid color: {color}. Must be one of {valid_colors}")
    
    # Push color to XCom for downstream tasks
    context['ti'].xcom_push(key='color', value=color)
    print(f"Validated color parameter: {color}")
    return color


def download_mondo_terms(**context):
    """
    Download Mondo OBO file from GitHub releases and upload to S3.
    Retrieves the latest mondo.obo file and stores version metadata.
    """
    s3_bucket = f"cqgc-{ENV}-app-datalake"
    s3_key = "raw/landing/mondo/mondo.obo"
    
    # GitHub releases API URL
    releases_url = "https://api.github.com/repos/monarch-initiative/mondo/releases/latest"
    
    try:
        # Get latest release info
        response = requests.get(releases_url, timeout=60)
        response.raise_for_status()
        release_data = response.json()
        
        # Extract version from tag name (e.g., "v2023-01-01")
        version = release_data.get('tag_name', 'unknown')
        
        # Find the OBO file download URL
        download_url = None
        for asset in release_data.get('assets', []):
            if asset['name'].endswith('.obo'):
                download_url = asset['browser_download_url']
                break
        
        if not download_url:
            # Fallback to constructing URL from release
            download_url = f"https://github.com/monarch-initiative/mondo/releases/download/{version}/mondo.obo"
        
        # Download the OBO file
        print(f"Downloading Mondo OBO from: {download_url}")
        obo_response = requests.get(download_url, timeout=300)
        obo_response.raise_for_status()
        
        obo_content = obo_response.content
        
        # Upload to S3
        s3_client = boto3.client('s3')
        s3_client.put_object(
            Bucket=s3_bucket,
            Key=s3_key,
            Body=obo_content,
            Metadata={'version': version}
        )
        
        print(f"Uploaded mondo.obo to s3://{s3_bucket}/{s3_key}")
        
        # Push version to XCom for downstream tasks
        context['ti'].xcom_push(key='mondo_version', value=version)
        
        return version
        
    except Exception as e:
        print(f"Error downloading Mondo terms: {str(e)}")
        raise


def check_version_skip(**context):
    """
    Check if processing should be skipped based on version.
    Returns task_id to branch to or 'skip_processing' if already up-to-date.
    """
    # This function can be extended to check if the version is already processed
    # For now, always proceed with processing
    return 'normalized_mondo_terms'


with DAG(
    'etl_import_mondo',
    default_args=default_args,
    description='ETL pipeline for importing Mondo ontology data',
    schedule_interval=None,
    start_date=datetime(2022, 1, 1),
    catchup=False,
    params={'color': 'blue'},
    tags=['etl', 'mondo', 'bioinformatics', 'clinical-genomics'],
) as dag:

    # Task 1: Validate parameters
    params_validate = PythonOperator(
        task_id='params_validate',
        python_callable=validate_params,
    )

    # Task 2: Download Mondo terms
    download_mondo_terms = PythonOperator(
        task_id='download_mondo_terms',
        python_callable=download_mondo_terms,
    )

    # Task 3: Normalize Mondo terms using Spark
    normalized_mondo_terms = SparkSubmitOperator(
        task_id='normalized_mondo_terms',
        application='',  # Application path will be provided via spark parameters
        java_class='bio.ferlab.HPOMain',
        conf={
            'spark.kubernetes.context': 'ETL',
            'spark.executor.instances': '2',
            'spark.executor.memory': '4g',
            'spark.driver.memory': '2g',
        },
        application_args=[
            '--input', 's3://cqgc-{{ var.value.environment | default("dev") }}-app-datalake/raw/landing/mondo/mondo.obo',
            '--output', 's3://cqgc-{{ var.value.environment | default("dev") }}-app-datalake/public/mondo_terms',
            '--exclude-root', 'MONDO:0700096',
            '--config', 'config-etl-medium',
        ],
        env_vars={
            'SPARK_HOME': '/opt/spark',
        },
        conn_id='spark_default',
        verbose=True,
    )

    # Task 4: Index Mondo terms to Elasticsearch
    index_mondo_terms = SparkSubmitOperator(
        task_id='index_mondo_terms',
        application='',
        java_class='bio.ferlab.clin.etl.es.Indexer',
        conf={
            'spark.kubernetes.context': 'ETL',
            'spark.executor.instances': '1',
            'spark.executor.memory': '2g',
            'spark.driver.memory': '2g',
        },
        application_args=[
            '--input', 's3://cqgc-{{ var.value.environment | default("dev") }}-app-datalake/public/mondo_terms',
            '--index-name', 'mondo',
            '--index-type', 'mondo_terms',
            '--config-file', f'config/{ENV}.conf',
            '--template', 'mondo_terms_template.json',
        ],
        env_vars={
            'SPARK_HOME': '/opt/spark',
        },
        conn_id='spark_default',
        verbose=True,
    )

    # Task 5: Publish Mondo data
    publish_mondo = SparkSubmitOperator(
        task_id='publish_mondo',
        application='',
        java_class='bio.ferlab.clin.etl.es.Publisher',
        conf={
            'spark.kubernetes.context': 'ETL',
            'spark.executor.instances': '1',
            'spark.executor.memory': '2g',
            'spark.driver.memory': '1g',
        },
        application_args=[
            '--index-name', 'mondo',
            '--color', '{{ params.color }}',
        ],
        env_vars={
            'SPARK_HOME': '/opt/spark',
        },
        conn_id='spark_default',
        verbose=True,
    )

    # Task 6: Send Slack notification
    slack = SlackWebhookOperator(
        task_id='slack',
        http_conn_id='slack_webhook',
        message=(
            ':white_check_mark: Mondo ETL Pipeline Completed Successfully\n'
            '*Pipeline:* etl_import_mondo\n'
            '*Environment:* {{ var.value.environment | default("dev") }}\n'
            '*Color:* {{ params.color }}\n'
            '*Execution Date:* {{ ds }}'
        ),
        username='Airflow',
    )

    # Define task dependencies (linear topology)
    params_validate >> download_mondo_terms >> normalized_mondo_terms >> index_mondo_terms >> publish_mondo >> slack