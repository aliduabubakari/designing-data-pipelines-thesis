from datetime import datetime, timedelta
import logging

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.cncf.kubernetes.operators.spark_kubernetes import SparkKubernetesOperator
from airflow.providers.cncf.kubernetes.sensors.spark_kubernetes import SparkKubernetesSensor
from airflow.providers.slack.operators.slack import SlackAPIPostOperator

# Default arguments for the DAG
default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'start_date': datetime(2022, 1, 1),
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

def validate_params(**kwargs):
    """Validate pipeline parameters."""
    color = kwargs['params'].get('color')
    if not color:
        raise ValueError("Parameter 'color' is required for this pipeline.")
    logging.info(f"Parameter 'color' validated: {color}")

def download_mondo_terms(**kwargs):
    """
    Download Mondo OBO file from GitHub releases and upload to S3.
    Mechanism: http_request + object_storage
    """
    import requests
    # Mocking the download and S3 upload logic
    url = "https://github.com/monarch-initiative/mondo/releases"
    logging.info(f"Downloading Mondo OBO from {url}")
    # In a real scenario, use requests to get the latest release asset and boto3 to upload to S3
    # bucket = f"cqgc-{{env}}-app-datalake/raw/landing/mondo"
    version = "2023-10-01"  # Mocked version
    kwargs['ti'].xcom_push(key='mondo_version', value=version)
    logging.info(f"Downloaded version {version} and uploaded to S3.")

with DAG(
    dag_id='Ferlab-Ste-Justine__clin-pipelines-dags__etl_import_mondo',
    default_args=default_args,
    description='ETL pipeline for importing Mondo ontology data',
    schedule_interval=None,
    catchup=False,
    params={
        "color": "blue",
        "env": "dev"
    },
    tags=['bioinformatics', 'clinical-genomics', 'mondo'],
) as dag:

    params_validate = PythonOperator(
        task_id='params_validate',
        python_callable=validate_params,
    )

    download_mondo_terms = PythonOperator(
        task_id='download_mondo_terms',
        python_callable=download_mondo_terms,
    )

    # Spark jobs are implemented as a combination of SparkKubernetesOperator and SparkKubernetesSensor
    # to ensure the pipeline waits for the container to complete (Mechanism: container_run)
    
    normalized_mondo_terms = SparkKubernetesOperator(
        task_id='normalized_mondo_terms',
        application_file="mondo_normalize_spec.yaml", # Reference to a K8s SparkApplication spec
        params={
            "spark_class": "bio.ferlab.HPOMain",
            "spark_config": "config-etl-medium",
            "k8s_context": "ETL",
            "exclude_root": "MONDO:0700096",
            "input_file": "mondo-base.obo",
            "output_path": "public/mondo_terms"
        },
        do_xcom_push=True
    )

    # Sensor to wait for the Spark job to finish
    wait_for_normalized = SparkKubernetesSensor(
        task_id='wait_for_normalized_mondo_terms',
        application_name="{{ task_instance.xcom_pull(task_ids='normalized_mondo_terms') }}",
        poke_interval=30,
        timeout=3600
    )

    index_mondo_terms = SparkKubernetesOperator(
        task_id='index_mondo_terms',
        application_file="mondo_index_spec.yaml",
        params={
            "spark_class": "bio.ferlab.clin.etl.es.Indexer",
            "spark_config": "config-etl-singleton",
            "index_name": "mondo",
            "index_type": "mondo_terms",
            "config_file": "config/{{ params.env }}.conf",
            "template": "mondo_terms_template.json"
        },
        do_xcom_push=True
    )

    wait_for_index = SparkKubernetesSensor(
        task_id='wait_for_index_mondo_terms',
        application_name="{{ task_instance.xcom_pull(task_ids='index_mondo_terms') }}",
        poke_interval=30,
        timeout=3600
    )

    publish_mondo = SparkKubernetesOperator(
        task_id='publish_mondo',
        application_file="mondo_publish_spec.yaml",
        params={
            "color": "{{ params.color }}",
            "index": "mondo"
        },
        do_xcom_push=True
    )

    wait_for_publish = SparkKubernetesSensor(
        task_id='wait_for_publish_mondo',
        application_name="{{ task_instance.xcom_pull(task_ids='publish_mondo') }}",
        poke_interval=30,
        timeout=3600
    )

    slack_notification = SlackAPIPostOperator(
        task_id='slack',
        channel="#clinical-genomics-alerts",
        token="SLACK_API_TOKEN", # Should be stored in Airflow Connections/Variables
        text="Mondo ETL pipeline completed successfully. Data has been indexed and published.",
    )

    # Define the linear topology
    params_validate >> download_mondo_terms >> normalized_mondo_terms >> wait_for_normalized \
        >> index_mondo_terms >> wait_for_index >> publish_mondo >> wait_for_publish >> slack_notification