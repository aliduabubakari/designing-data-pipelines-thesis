import os
import requests
import boto3
from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.cncf.kubernetes.operators.pod import KubernetesPodOperator
from airflow.providers.slack.operators.slack_webhook import SlackWebhookOperator

def validate_params(**context):
    color = context['params'].get('color', 'default')
    if not color:
        raise ValueError("Pipeline parameter 'color' is required.")
    print(f"Validated pipeline parameter: color={color}")
    return color

def download_mondo_terms(**context):
    releases_url = "https://api.github.com/repos/monarch-initiative/mondo/releases/latest"
    headers = {"Accept": "application/vnd.github.v3+json"}
    response = requests.get(releases_url, headers=headers)
    response.raise_for_status()
    release_data = response.json()
    version = release_data.get('tag_name', 'unknown')

    asset_url = None
    for asset in release_data.get('assets', []):
        if asset['name'] == 'mondo-base.obo':
            asset_url = asset['browser_download_url']
            break
    if not asset_url:
        raise ValueError("mondo-base.obo asset not found in latest Mondo release.")

    obo_content = requests.get(asset_url).content

    env = os.environ.get('ENV', 'dev')
    bucket = f"cqgc-{env}-app-datalake"
    s3_key = "raw/landing/mondo/mondo.obo"

    s3_client = boto3.client('s3')
    s3_client.put_object(Bucket=bucket, Key=s3_key, Body=obo_content)

    context['task_instance'].xcom_push(key='mondo_version', value=version)
    print(f"Successfully downloaded mondo.obo (version: {version}) to s3://{bucket}/{s3_key}")
    return version

with DAG(
    dag_id='etl_import_mondo',
    default_args={
        'owner': 'airflow',
        'depends_on_past': False,
        'email_on_failure': False,
        'email_on_retry': False,
        'retries': 1,
        'retry_delay': timedelta(minutes=5),
    },
    description='ETL pipeline for importing Mondo ontology data',
    schedule_interval=None,
    start_date=datetime(2022, 1, 1),
    catchup=False,
    tags=['bioinformatics', 'etl', 'mondo'],
    params={'color': 'default'}
) as dag:

    params_validate_task = PythonOperator(
        task_id='params_validate',
        python_callable=validate_params,
    )

    download_mondo_task = PythonOperator(
        task_id='download_mondo_terms',
        python_callable=download_mondo_terms,
    )

    normalized_mondo_task = KubernetesPodOperator(
        task_id='normalized_mondo_terms',
        image='apache/spark:3.3.1',
        name='spark-normalize-mondo',
        namespace='ETL',
        kubernetes_conn_id='kubernetes_default',
        arguments=[
            '--class', 'bio.ferlab.HPOMain',
            '--conf', 'spark.executor.memory=4g',
            '--conf', 'spark.app.name=normalize-mondo',
            'local:///opt/spark/jars/mondo-normalizer.jar',
            '--input', 's3://cqgc-${ENV}-app-datalake/raw/landing/mondo/mondo.obo',
            '--output', 's3://cqgc-${ENV}-app-datalake/public/mondo_terms',
            '--exclude_root', 'MONDO:0700096'
        ],
        env_vars={'ENV': os.environ.get('ENV', 'dev')},
        get_logs=True,
        do_xcom_push=False,
    )

    index_mondo_task = KubernetesPodOperator(
        task_id='index_mondo_terms',
        image='apache/spark:3.3.1',
        name='spark-index-mondo',
        namespace='default',
        kubernetes_conn_id='kubernetes_default',
        arguments=[
            '--class', 'bio.ferlab.clin.etl.es.Indexer',
            '--conf', 'spark.executor.memory=2g',
            '--conf', 'spark.app.name=index-mondo',
            'local:///opt/spark/jars/mondo-indexer.jar',
            '--index_name', 'mondo',
            '--index_type', 'mondo_terms',
            '--config_file', 'config/${ENV}.conf',
            '--input', 's3://cqgc-${ENV}-app-datalake/public/mondo_terms'
        ],
        env_vars={'ENV': os.environ.get('ENV', 'dev')},
        get_logs=True,
        do_xcom_push=False,
    )

    publish_mondo_task = KubernetesPodOperator(
        task_id='publish_mondo',
        image='apache/spark:3.3.1',
        name='spark-publish-mondo',
        namespace='default',
        kubernetes_conn_id='kubernetes_default',
        arguments=[
            '--class', 'bio.ferlab.clin.etl.es.Publisher',
            '--conf', 'spark.executor.memory=2g',
            '--conf', 'spark.app.name=publish-mondo',
            'local:///opt/spark/jars/mondo-publisher.jar',
            '--color', os.environ.get('COLOR', 'default'),
            '--index_name', 'mondo'
        ],
        env_vars={'ENV': os.environ.get('ENV', 'dev')},
        get_logs=True,
        do_xcom_push=False,
    )

    slack_notification_task = SlackWebhookOperator(
        task_id='slack',
        http_conn_id='slack_default',
        text='Mondo ETL pipeline completed successfully.',
        username='airflow-bot',
    )

    params_validate_task >> download_mondo_task >> normalized_mondo_task >> index_mondo_task >> publish_mondo_task >> slack_notification_task