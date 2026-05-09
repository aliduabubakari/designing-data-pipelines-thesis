from datetime import datetime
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
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
}

def validate_params(**context):
    """Validate pipeline parameters."""
    color = context['params'].get('color')
    if not color:
        raise ValueError("Parameter 'color' is required for this pipeline.")
    logging.info(f"Parameter 'color' validated: {color}")

def download_mondo_terms(**context):
    """
    Download Mondo OBO file from GitHub releases and upload to S3.
    Mechanism: http_request / python_callable
    """
    import requests
    url = "https://github.com/monarch-initiative/mondo/releases"
    logging.info(f"Downloading Mondo terms from {url}")
    # Logic to fetch latest release, download mondo.obo, and upload to S3
    # For the purpose of this DAG, we simulate the metadata output
    version = "2023-10-01"  # Simulated version
    context['ti'].xcom_push(key='mondo_version', value=version)
    logging.info(f"Downloaded Mondo version {version} and uploaded to S3.")

with DAG(
    dag_id='Ferlab-Ste-Justine__clin-pipelines-dags__etl_import_mondo',
    model_data='etl_import_mondo',
    default_args=default_args,
    description='ETL pipeline for importing Mondo ontology data',
    schedule_interval=None,
    start_date=datetime(2022, 1, 1),
    catchup=False,
    params={
        'color': 'blue',
        'env': 'dev'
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

    # Spark Job 1: Normalization
    # Mechanism: container_run (via SparkKubernetesOperator)
    normalized_mondo_terms = SparkKubernetesOperator(
        task_id='normalized_mondo_terms',
        application_file='spark_normalization_mondo.yaml', # Reference to a K8s SparkApplication manifest
        params={
            'spark_class': 'bio.ferlab.HPOMain',
            'spark_config': 'config-etl-medium',
            'k8s_context': 'ETL',
            'exclude_root': 'MONDO:0700096',
            'env': '{{ params.env }}'
        },
        do_xcom_push=True,
    )

    # Sensor to wait for Spark Normalization to complete
    wait_normalized_mondo_terms = SparkKubernetesSensor(
        task_id='wait_normalized_mondo_terms',
        application_name="{{ task_instance.xcom_pull(task_ids='normalized_mondo_terms') }}",
    )

    # Spark Job 2: Indexing
    index_mondo_terms = SparkKubernetesOperator(
        task_id='index_mondo_terms',
        application_file='spark_indexing_mondo.yaml',
        params={
            'spark_class': 'bio.ferlab.clin.etl.es.Indexer',
            'spark_config': 'config-etl-singleton',
            'index_name': 'mondo',
            'index_type': 'mondo_terms',
            'config_file': 'config/{{ params.env }}.conf',
            'env': '{{ params.env }}'
        },
        do_xcom_push=True,
    )

    wait_index_mondo_terms = SparkKubernetesSensor(
        task_id='wait_index_mondo_terms',
        application_name="{{ task_instance.xcom_pull(task_ids='index_mondo_terms') }}",
    )

    # Spark Job 3: Publishing
    publish_mondo = SparkKubernetesOperator(
        task_id='publish_mondo',
        application_file='spark_publish_mondo.yaml',
        params={
            'color': '{{ params.color }}',
            'env': '{{ params.env }}'
        },
        do_xcom_push=True,
    )

    wait_publish_mondo = SparkKubernetesSensor(
        task_id='wait_publish_mondo',
        application_name="{{ task_instance.xcom_pull(task_ids='publish_mondo') }}",
    )

    # Notification
    slack_notification = SlackAPIPostOperator(
        task_id='slack',
        channel='#clinical-genomics-alerts',
        token='SLACK_API_TOKEN', # Should be stored in Airflow Connections/Variables
        text="Mondo ETL pipeline completed successfully. Data has been indexed and published.",
    )

    # Define Dependencies
    params_validate >> download_mondo_terms >> normalized_mondo_terms >> wait_normalized_mondo_terms
    wait_normalized_mondo_terms >> index_mondo_terms >> wait_index_mondo_terms
    wait_index_mondo_terms >> publish_mondo >> wait_publish_mondo
    wait_publish_mondo >> slack_notification