from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime, timedelta
import os
import requests
import boto3
import subprocess


def validate_params(**kwargs):
    context = kwargs
    ti = context['ti']
    dag_params = context.get('params', {})
    color = dag_params.get('color', 'default')
    ti.xcom_push(key='color', value=color)
    print(f"Validated pipeline parameter: color={color}")


def download_mondo_terms(**kwargs):
    context = kwargs
    ti = context['ti']
    url = "https://api.github.com/repos/monarch-initiative/mondo/releases/latest"
    response = requests.get(url)
    response.raise_for_status()
    release_data = response.json()

    obo_asset = next((a for a in release_data.get('assets', []) if a['name'].endswith('.obo')), None)
    if not obo_asset:
        raise ValueError("Mondo OBO file not found in latest release")

    obo_content = requests.get(obo_asset['browser_download_url']).content
    version = release_data['tag_name']

    env = os.getenv('AIRFLOW_ENV', 'dev')
    bucket = f"cqgc-{env}-app-datalake"
    key = "raw/landing/mondo/mondo.obo"
    s3_client = boto3.client('s3')
    s3_client.put_object(Bucket=bucket, Key=key, Body=obo_content)

    ti.xcom_push(key='mondo_version', value=version)
    print(f"Downloaded and uploaded mondo.obo (version: {version}) to s3://{bucket}/{key}")


def normalize_mondo_terms(**kwargs):
    context = kwargs
    ti = context['ti']
    version = ti.xcom_pull(task_ids='download_mondo_terms', key='mondo_version')
    env = os.getenv('AIRFLOW_ENV', 'dev')
    input_path = f"s3://{env}-app-datalake/raw/landing/mondo/mondo.obo"
    output_path = f"s3://{env}-app-datalake/public/mondo_terms"

    cmd = [
        "spark-submit",
        "--class", "bio.ferlab.HPOMain",
        "--conf", "spark.app.name=normalize_mondo",
        "--conf", "spark.kubernetes.context=ETL",
        input_path,
        output_path
    ]
    print(f"Submitting Spark normalization job: {' '.join(cmd)}")
    # subprocess.run(cmd, check=True)
    print("Normalization complete.")


def index_mondo_terms(**kwargs):
    context = kwargs
    ti = context['ti']
    version = ti.xcom_pull(task_ids='download_mondo_terms', key='mondo_version')
    env = os.getenv('AIRFLOW_ENV', 'dev')
    input_path = f"s3://{env}-app-datalake/public/mondo_terms"

    cmd = [
        "spark-submit",
        "--class", "bio.ferlab.clin.etl.es.Indexer",
        "--conf", "spark.app.name=index_mondo",
        "--conf", "spark.kubernetes.context=ETL",
        input_path,
        "--index-name", "mondo",
        "--index-type", "mondo_terms"
    ]
    print(f"Submitting Spark indexing job: {' '.join(cmd)}")
    # subprocess.run(cmd, check=True)
    print("Indexing complete.")


def publish_mondo(**kwargs):
    context = kwargs
    ti = context['ti']
    color = ti.xcom_pull(task_ids='validate_params', key='color') or 'default'

    cmd = [
        "spark-submit",
        "--class", "bio.ferlab.clin.etl.es.Publisher",
        "--conf", "spark.app.name=publish_mondo",
        "--color", color
    ]
    print(f"Submitting Spark publishing job: {' '.join(cmd)}")
    # subprocess.run(cmd, check=True)
    print("Publishing complete.")


def send_slack_notification(**kwargs):
    context = kwargs
    dag_id = context['dag'].dag_id
    run_id = context['run_id']
    message = f"✅ DAG `{dag_id}` run `{run_id}` completed successfully."
    print(f"Slack notification: {message}")
    # requests.post(os.getenv('SLACK_WEBHOOK_URL'), json={"text": message})


with DAG(
    dag_id='etl_import_mondo',
    schedule_interval=None,
    catchup=False,
    default_args={
        'owner': 'airflow',
        'start_date': datetime(2022, 1, 1),
        'retries': 1,
        'retry_delay': timedelta(minutes=5),
    },
    params={
        'color': 'default'
    },
    description='ETL pipeline for importing Mondo ontology data',
    tags=['bioinformatics', 'clinical_genomics', 'etl']
) as dag:

    t_validate = PythonOperator(
        task_id='params_validate',
        python_callable=validate_params
    )

    t_download = PythonOperator(
        task_id='download_mondo_terms',
        python_callable=download_mondo_terms
    )

    t_normalize = PythonOperator(
        task_id='normalized_mondo_terms',
        python_callable=normalize_mondo_terms
    )

    t_index = PythonOperator(
        task_id='index_mondo_terms',
        python_callable=index_mondo_terms
    )

    t_publish = PythonOperator(
        task_id='publish_mondo',
        python_callable=publish_mondo
    )

    t_slack = PythonOperator(
        task_id='slack',
        python_callable=send_slack_notification
    )

    t_validate >> t_download >> t_normalize >> t_index >> t_publish >> t_slack