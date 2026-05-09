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
    color = kwargs['params'].get('color')
    if not color:
        raise ValueError("Parameter 'color' is required.")
    logging.info(f"Parameters validated. Color: {color}")

def download_mondo_terms(**kwargs):
    url = "https://github.com/monarch-initiative/mondo/releases"
    logging.info(f"Fetching Mondo releases from {url}")
    # Mocking the download and upload process
    # In reality, this would use requests to find the latest .obo and boto3 to upload to S3
    version = "latest" 
    kwargs['ti'].xcom_push(key='mondo_version', value=version)
    logging.info(f"Downloaded mondo.obo version {version} and uploaded to S3.")

def send_slack_notification(**kwargs):
    logging.info("Sending Slack notification: ETL Mondo Import Completed Successfully.")

with DAG(
    'etl_import_mondo',
    default_args=default_args,
    description='ETL pipeline for importing Mondo ontology data',
    schedule_interval=None,
    catchup=False,
    params={
        "color": "blue"
    },
) as dag:

    params_validate = PythonOperator(
        task_id='params_validate',
        python_callable=validate_params,
    )

    download_mondo_terms = PythonOperator(
        task_id='download_mondo_terms',
        python_callable=download_mondo_terms,
    )

    # Mechanism: spark_job implemented via KubernetesPodOperator
    normalized_mondo_terms = KubernetesPodOperator(
        task_id='normalized_mondo_terms',
        name='normalize-mondo-terms',
        namespace='etl',
        image='spark-executor-image:latest',  # Placeholder image
        cmds=["spark-submit"],
        arguments=[
            "--class", "bio.ferlab.HPOMain",
            "--conf", "spark.config=config-etl-medium",
            "--exclude-root", "MONDO:0700096",
            "s3://cqgc-env-app-datalake/raw/landing/mondo/mondo.obo"
        ],
        get_logs=True,
    )

    index_mondo_terms = KubernetesPodOperator(
        task_id='index_mondo_terms',
        name='index-mondo-terms',
        namespace='etl',
        image='spark-executor-image:latest',
        cmds=["spark-submit"],
        arguments=[
            "--class", "bio.ferlab.clin.etl.es.Indexer",
            "--conf", "spark.config=config-etl-singleton",
            "--index-name", "mondo",
            "--index-type", "mondo_terms",
            "--config-file", "config/prod.conf",
            "--template", "mondo_terms_template.json"
        ],
        get_logs=True,
    )

    publish_mondo = KubernetesPodOperator(
        task_id='publish_mondo',
        name='publish-mondo',
        namespace='etl',
        image='spark-executor-image:latest',
        cmds=["spark-submit"],
        arguments=[
            "--color", "{{ params.color }}"
        ],
        get_logs=True,
    )

    slack = PythonOperator(
        task_id='slack',
        python_callable=send_slack_notification,
    )

    # Define Dependencies
    params_validate >> download_mondo_terms >> normalized_mondo_terms >> index_mondo_terms >> publish_mondo >> slack