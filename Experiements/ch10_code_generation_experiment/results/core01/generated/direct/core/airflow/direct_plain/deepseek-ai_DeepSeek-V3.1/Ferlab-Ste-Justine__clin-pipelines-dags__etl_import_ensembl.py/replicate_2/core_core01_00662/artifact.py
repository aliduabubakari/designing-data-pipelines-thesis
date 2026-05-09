import os
from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.dummy import DummyOperator
from airflow.providers.amazon.aws.transfers.s3_to_redshift import S3ToRedshiftOperator
from airflow.providers.http.sensors.http import HttpSensor
from airflow.providers.amazon.aws.hooks.s3 import S3Hook
from airflow.providers.cncf.kubernetes.operators.spark_kubernetes import SparkKubernetesOperator
import requests
import hashlib

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'start_date': datetime(2022, 1, 1),
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

def download_ensembl_files(**kwargs):
    base_url = "http://ftp.ensembl.org/pub/current_tsv/homo_sapiens/"
    types = ['canonical', 'ena', 'entrez', 'refseq', 'uniprot']
    s3_hook = S3Hook(aws_conn_id='aws_default')
    bucket_name = 'cqgc-{env}-app-datalake'.format(env=os.getenv('ENV', 'dev'))
    
    # Download checksums file
    checksums_url = base_url + "CHECKSUMS"
    checksums_response = requests.get(checksums_url)
    checksums_content = checksums_response.text
    
    for file_type in types:
        filename = f"Homo_sapiens.GRCh38.{{version}}.{file_type}.tsv.gz"
        file_url = base_url + filename
        local_file_path = f"/tmp/{filename}"
        
        # Download file
        response = requests.get(file_url)
        with open(local_file_path, 'wb') as f:
            f.write(response.content)
        
        # Verify checksum (simplified)
        # In production, implement proper checksum verification from CHECKSUMS file
        
        # Upload to S3
        s3_key = f"raw/landing/ensembl/{filename}"
        s3_hook.load_file(
            filename=local_file_path,
            key=s3_key,
            bucket_name=bucket_name,
            replace=True
        )
        
        # Clean up local file
        os.remove(local_file_path)

with DAG(
    'etl_import_ensembl',
    default_args=default_args,
    description='ETL pipeline for importing Ensembl genomic data',
    schedule_interval=None,
    catchup=False,
    tags=['genomics', 'ensembl'],
) as dag:

    start = DummyOperator(task_id='start')
    
    download_and_upload_files = PythonOperator(
        task_id='download_and_upload_ensembl_files',
        python_callable=download_ensembl_files,
        provide_context=True,
    )
    
    process_with_spark = SparkKubernetesOperator(
        task_id='process_ensembl_mapping_with_spark',
        namespace="default",
        application_file="spark_app.yaml",
        kubernetes_conn_id="kubernetes_default",
        do_xcom_push=True,
    )
    
    end = DummyOperator(task_id='end')
    
    start >> download_and_upload_files >> process_with_spark >> end