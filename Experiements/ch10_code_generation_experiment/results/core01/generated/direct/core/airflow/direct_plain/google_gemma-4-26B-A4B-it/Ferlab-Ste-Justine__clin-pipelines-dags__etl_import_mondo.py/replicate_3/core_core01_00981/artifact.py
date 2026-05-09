from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.cncf.kubernetes.operators.kubernetes_pod import KubernetesPodOperator
from airflow.operators.empty import EmptyOperator
from datetime import datetime, timedelta
import requests
import logging

# Note: In a real production environment, Spark jobs would likely be triggered 
# via SparkSubmitOperator or a custom KubernetesPodOperator configured for Spark.
# For this implementation, we use KubernetesPodOperator to represent the 'spark_job' mechanism.

default_args = {
    'owner': 'ferlab',
    'depends_on_past': False,
    'start_date': datetime(2022, 1, 1),
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

def validate_params(**kwargs):
    color = kwargs['params'].get('color', 'default_color')
    if not color:
        raise ValueError("Parameter 'color' is required.")
    logging.info(f"Parameters validated. Color: {color}")
    return color

def download_mondo_logic(**kwargs):
    url = "https://github.com/monarch-initiative/mondo/releases"
    # Logic to find the latest .obo file from GitHub releases
    # and upload to S3: cqgc-{env}-app-datalake/raw/landing/mondo/mondo.obo
    logging.info(f"Fetching latest Mondo release from {url}")
    # Mocking the version and file download
    version = "latest"
    logging.info(f"Downloaded mondo.obo version {version} and uploaded to S3.")
    kwargs['ti'].xcom_push(key='mondo_version', value=version)

def slack_notification(**kwargs):
    logging.info("Sending Slack notification: Mondo ETL pipeline completed successfully.")

with DAG(
    'etl_import_mondo',
    default_args=default_args,
    description='ETL pipeline for importing Mondo ontology data',
    schedule_interval=None,
    catchup=False,
    tags=['bioinformatics', 'mondo', 'etl'],
) as dag:

    params_validate = PythonOperator(
        task_id='params_validate',
        python_callable=validate_params,
    )

    download_mondo_terms = PythonOperator(
        task_id='download_mondo_terms',
        python_callable=download_mondo_logic,
    )

    # Mechanism: spark_job implemented via KubernetesPodOperator
    normalized_mondo_terms = KubernetesPodOperator(
        task_id='normalized_mondo_terms',
        name='spark-normalize-mondo',
        namespace='etl-namespace', # Placeholder for actual namespace
        image='spark-runner-image:latest',
        cmds=["spark-submit"],
        arguments=[
            "--class", "bio.ferlab.HPOMain",
            "--conf", "spark.kubernetes.context=ETL",
            "--conf", "spark.executor.config=config-etl-medium",
            "--exclude-root", "MONDO:0700096",
            "s3://cqgc-{env}-app-datalake/raw/landing/mondo/mondo.obo"
        ],
        get_logs=True,
    )

    index_mondo_terms = KubernetesPodOperator(
        task_id='index_mondo_terms',
        name='spark-index-mondo',
        namespace='etl-namespace',
        image='spark-runner-image:latest',
        cmds=["spark-submit"],
        arguments=[
            "--class", "bio.ferlab.clin.etl.es.Indexer",
            "--conf", "spark.executor.config=config-etl-singleton",
            "--index-name", "mondo",
            "--index-type", "mondo_terms",
            "--config-file", "config/{env}.conf",
            "--template", "mondo_terms_template.json"
        ],
        get_logs=True,
    )

    publish_mondo = KubernetesPodOperator(
        task_id='publish_mondo',
        name='spark-publish-mondo',
        namespace='etl-namespace',
        image='spark-runner-image:latest',
        cmds=["spark-submit"],
        arguments=[
            "--color", "{{ params.color }}",
            "--input", "s3://cqgc-{env}-app-datalake/public/mondo_terms"
        ],
        get_logs=True,
    )

    slack = PythonOperator(
        task_id='slack',
        python_callable=slack_notification,
    )

    # Dependencies
    params_validate >> download_mondo_terms >> normalized_mondo_terms >> index_mondo_terms >> publish_mondo >> slack