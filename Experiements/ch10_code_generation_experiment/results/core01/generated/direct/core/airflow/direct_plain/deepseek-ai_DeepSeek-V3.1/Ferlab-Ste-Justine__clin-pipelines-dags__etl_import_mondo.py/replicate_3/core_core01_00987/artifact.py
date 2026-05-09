from datetime import datetime
from airflow import DAG
from airflow.operators.python import PythonOperator, BranchPythonOperator
from airflow.operators.empty import EmptyOperator
from airflow.providers.http.sensors.http import HttpSensor
from airflow.providers.amazon.aws.transfers.http_to_s3 import HttpToS3Operator
from airflow.providers.elasticsearch.hooks.elasticsearch import ElasticsearchHook
from airflow.providers.cncf.kubernetes.operators.spark_kubernetes import SparkKubernetesOperator
from airflow.providers.slack.notifications.slack import SlackNotifier
from airflow.models import Variable
import requests

default_args = {
    'owner': 'airflow',
    'start_date': datetime(2022, 1, 1),
    'retries': 1,
}

def validate_params(**kwargs):
    color = kwargs.get('params', {}).get('color')
    if not color:
        raise ValueError("Parameter 'color' is required")
    return color

def download_mondo_terms(**kwargs):
    ti = kwargs['ti']
    version_url = "https://api.github.com/repos/monarch-initiative/mondo/releases/latest"
    response = requests.get(version_url)
    response.raise_for_status()
    latest_version = response.json()['tag_name']
    
    download_url = f"https://github.com/monarch-initiative/mondo/releases/download/{latest_version}/mondo.obo"
    ti.xcom_push(key='mondo_version', value=latest_version)
    return download_url

def check_version(**kwargs):
    ti = kwargs['ti']
    latest_version = ti.xcom_pull(task_ids='download_mondo_terms', key='mondo_version')
    es_hook = ElasticsearchHook(elasticsearch_conn_id='elasticsearch_default')
    es = es_hook.get_conn()
    
    try:
        current_version_doc = es.get(index='mondo', id='version_info')
        current_version = current_version_doc['_source']['version']
        if current_version == latest_version:
            return 'skip_processing'
    except:
        pass
    return 'normalized_mondo_terms'

def send_slack_notification(**kwargs):
    slack_notifier = SlackNotifier(
        slack_conn_id='slack_default',
        text="Mondo ETL pipeline completed successfully."
    )
    slack_notifier.notify(context=kwargs)

with DAG(
    'etl_import_mondo',
    default_args=default_args,
    schedule_interval=None,
    catchup=False,
    params={'color': None},
) as dag:

    params_validate = PythonOperator(
        task_id='params_validate',
        python_callable=validate_params,
        provide_context=True,
    )

    download_mondo_terms = PythonOperator(
        task_id='download_mondo_terms',
        python_callable=download_mondo_terms,
        provide_context=True,
    )

    version_check = BranchPythonOperator(
        task_id='version_check',
        python_callable=check_version,
        provide_context=True,
    )

    skip_processing = EmptyOperator(task_id='skip_processing')

    normalized_mondo_terms = SparkKubernetesOperator(
        task_id='normalized_mondo_terms',
        application_file="spark_normalize_mondo.yaml",
        namespace="airflow",
        kubernetes_conn_id="kubernetes_default",
        do_xcom_push=True,
        params={
            'spark_class': 'bio.ferlab.HPOMain',
            'spark_config': 'config-etl-medium',
            'exclude_root': 'MONDO:0700096'
        }
    )

    index_mondo_terms = SparkKubernetesOperator(
        task_id='index_mondo_terms',
        application_file="spark_index_mondo.yaml",
        namespace="airflow",
        kubernetes_conn_id="kubernetes_default",
        params={
            'spark_class': 'bio.ferlab.clin.etl.es.Indexer',
            'spark_config': 'config-etl-singleton',
            'index_name': 'mondo',
            'index_type': 'mondo_terms',
            'config_file': 'config/{{ dag_run.conf.get("env", "dev") }}.conf'
        }
    )

    publish_mondo = SparkKubernetesOperator(
        task_id='publish_mondo',
        application_file="spark_publish_mondo.yaml",
        namespace="airflow",
        kubernetes_conn_id="kubernetes_default",
        params={
            'color': '{{ params.color }}'
        }
    )

    slack_notification = PythonOperator(
        task_id='slack',
        python_callable=send_slack_notification,
        provide_context=True,
    )

    params_validate >> download_mondo_terms >> version_check
    version_check >> [normalized_mondo_terms, skip_processing]
    normalized_mondo_terms >> index_mondo_terms >> publish_mondo >> slack_notification
    skip_processing >> slack_notification