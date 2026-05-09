import json
import os
from datetime import datetime, timedelta
from typing import Dict, Any

from airflow import DAG
from airflow.decorators import task
from airflow.exceptions import AirflowSkipException
from airflow.models import Variable
from airflow.operators.python import PythonOperator, BranchPythonOperator
from airflow.providers.amazon.aws.hooks.s3 import S3Hook
from airflow.providers.amazon.aws.operators.s3 import S3CopyObjectOperator
from airflow.providers.cncf.kubernetes.operators.spark_kubernetes import SparkKubernetesOperator
from airflow.providers.cncf.kubernetes.sensors.spark_kubernetes import SparkKubernetesSensor
from airflow.providers.elasticsearch.hooks.elasticsearch import ElasticsearchHook
from airflow.providers.http.operators.http import SimpleHttpOperator
from airflow.providers.slack.operators.slack_webhook import SlackWebhookOperator
from airflow.utils.trigger_rule import TriggerRule

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

with DAG(
    dag_id='Ferlab-Ste-Justine__clin-pipelines-dags__etl_import_mondo',
    default_args=default_args,
    description='ETL pipeline for importing Mondo ontology data',
    schedule_interval=None,
    start_date=datetime(2022, 1, 1),
    catchup=False,
    tags=['bioinformatics', 'clinical-genomics', 'etl'],
) as dag:

    @task(task_id='params_validate')
    def params_validate(color: str) -> Dict[str, Any]:
        """
        Validate pipeline parameters.
        """
        if not color:
            raise ValueError("Parameter 'color' is required.")
        # Additional validation logic can be added here
        return {'color': color, 'status': 'validated'}

    @task(task_id='download_mondo_terms')
    def download_mondo_terms(**context) -> Dict[str, Any]:
        """
        Download Mondo OBO file from GitHub releases and upload to S3.
        """
        import requests
        from urllib.parse import urljoin

        s3_hook = S3Hook(aws_conn_id='aws_default')
        bucket_name = f"cqgc-{Variable.get('env', default_var='dev')}-app-datalake"
        raw_key = 'raw/landing/mondo/mondo.obo'

        # Fetch latest release info
        releases_url = 'https://api.github.com/repos/monarch-initiative/mondo/releases/latest'
        response = requests.get(releases_url)
        response.raise_for_status()
        release_data = response.json()
        assets = release_data.get('assets', [])

        # Find the OBO asset
        obo_asset = None
        for asset in assets:
            if asset['name'].endswith('.obo'):
                obo_asset = asset
                break

        if not obo_asset:
            raise ValueError("No OBO file found in the latest release.")

        download_url = obo_asset['browser_download_url']
        version = release_data['tag_name']

        # Check if version already processed (simplified version check)
        # In a real scenario, you might store processed version metadata
        # For now, we'll always download
        # Download the file
        obo_response = requests.get(download_url)
        obo_response.raise_for_status()
        obo_content = obo_response.content

        # Upload to S3
        s3_hook.load_bytes(
            bytes_data=obo_content,
            key=raw_key,
            bucket_name=bucket_name,
            replace=True
        )

        # Store version in XCom for downstream tasks
        context['ti'].xcom_push(key='mondo_version', value=version)
        return {
            'file_key': raw_key,
            'bucket': bucket_name,
            'version': version,
            'status': 'downloaded'
        }

    def _get_spark_operator(task_id: str, spark_class: str, spark_config: str, k8s_context: str = 'ETL', **extra_params):
        """
        Helper to create SparkKubernetesOperator with common configuration.
        """
        env = Variable.get('env', default_var='dev')
        return SparkKubernetesOperator(
            task_id=task_id,
            namespace='spark',
            application_file={
                "apiVersion": "sparkoperator.k8s.io/v1beta2",
                "kind": "SparkApplication",
                "metadata": {"name": f"{task_id.replace('_', '-')}-{env}"},
                "spec": {
                    "type": "Scala",
                    "mode": "cluster",
                    "image": "ghcr.io/ferlabbio/cqgc-etl:latest",
                    "imagePullPolicy": "Always",
                    "mainClass": spark_class,
                    "arguments": [
                        f"--config", f"config/{env}.conf",
                        *[f"--{k}", str(v) for k, v in extra_params.items() if v is not None]
                    ],
                    "sparkVersion": "3.3.0",
                    "restartPolicy": {"type": "Never"},
                    "driver": {
                        "cores": 1,
                        "memory": "2G",
                        "serviceAccount": "spark"
                    },
                    "executor": {
                        "cores": 2,
                        "instances": 2,
                        "memory": "4G"
                    },
                    "hadoopConf": {
                        "fs.s3a.endpoint": Variable.get('s3_endpoint', default_var='s3.amazonaws.com'),
                        "fs.s3a.access.key": Variable.get('aws_access_key_id'),
                        "fs.s3a.secret.key": Variable.get('aws_secret_access_key'),
                        "fs.s3a.path.style.access": "true"
                    }
                }
            },
            kubernetes_conn_id=k8s_context,
            do_xcom_push=True,
        )

    # Normalize Mondo terms with Spark
    normalized_mondo_terms = _get_spark_operator(
        task_id='normalized_mondo_terms',
        spark_class='bio.ferlab.HPOMain',
        spark_config='config-etl-medium',
        k8s_context='ETL',
        exclude_root='MONDO:0700096',
        input='mondo-base.obo',
        output=f"s3a://cqgc-{Variable.get('env', default_var='dev')}-app-datalake/public/mondo_terms"
    )

    # Index Mondo terms to Elasticsearch
    index_mondo_terms = _get_spark_operator(
        task_id='index_mondo_terms',
        spark_class='bio.ferlab.clin.etl.es.Indexer',
        spark_config='config-etl-singleton',
        k8s_context='ETL',
        index_name='mondo',
        index_type='mondo_terms',
        config_file=f"config/{Variable.get('env', default_var='dev')}.conf",
        input=f"s3a://cqgc-{Variable.get('env', default_var='dev')}-app-datalake/public/mondo_terms",
        template='mondo_terms_template.json'
    )

    # Publish Mondo data
    publish_mondo = _get_spark_operator(
        task_id='publish_mondo',
        spark_class='bio.ferlab.clin.etl.publisher.Publisher',
        spark_config='config-etl-medium',
        k8s_context='ETL',
        color="{{ ti.xcom_pull(task_ids='params_validate', key='color') }}",
        index='mondo',
        version="{{ ti.xcom_pull(task_ids='download_mondo_terms', key='mondo_version') }}"
    )

    # Slack notification
    slack_notification = SlackWebhookOperator(
        task_id='slack',
        slack_webhook_conn_id='slack_webhook_default',
        message='Mondo ETL pipeline completed successfully.',
        username='Airflow',
        icon_emoji=':airflow:',
        trigger_rule=TriggerRule.ALL_SUCCESS
    )

    # Set up dependencies
    params_task = params_validate('{{ dag_run.conf.color if dag_run and dag_run.conf and dag_run.conf.color else "blue" }}')
    download_task = download_mondo_terms()
    params_task >> download_task >> normalized_mondo_terms >> index_mondo_terms >> publish_mondo >> slack_notification