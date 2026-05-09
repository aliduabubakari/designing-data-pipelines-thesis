from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.apache.spark.operators.spark_submit import SparkSubmitOperator
from datetime import datetime
import os
import base64
import boto3
import requests
import hashlib

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'start_date': datetime(2022, 1, 1),
    'retries': 0,
}

with DAG(
    'Ferlab-Ste-Justine__clin-pipelines-dags__etl_import_ensembl',
    default_args=default_args,
    description='ETL pipeline for importing Ensembl genomic data from FTP to object storage and processing with Spark',
    schedule_interval=None,
    catchup=False,
    tags=['genomics', 'ensembl'],
) as dag:

    def download_and_upload_ensembl(**context):
        env = os.getenv('ENV', 'dev')
        bucket = f'cqgc-{env}-app-datalake'
        prefix = 'raw/landing/ensembl/'
        base_url = 'http://ftp.ensembl.org/pub/current_tsv/homo_sapiens'
        types = ['canonical', 'ena', 'entrez', 'refseq', 'uniprot']
        s3_client = boto3.client('s3')

        checksums_url = f'{base_url}/CHECKSUMS'
        response = requests.get(checksums_url)
        response.raise_for_status()
        checksums_content = response.text
        checksums_dict = {}
        for line in checksums_content.splitlines():
            parts = line.strip().split('\t')
            if len(parts) == 2:
                md5, filename = parts
                checksums_dict[filename] = md5

        for type_ in types:
            filename = f'Homo_sapiens.GRCh38.{type_}.tsv.gz'
            if filename not in checksums_dict:
                raise ValueError(f'Filename {filename} not found in CHECKSUMS')
            expected_md5_hex = checksums_dict[filename]

            key = f'{prefix}{filename}'
            try:
                head = s3_client.head_object(Bucket=bucket, Key=key)
                content_md5_base64 = head.get('ContentMD5')
                if content_md5_base64:
                    md5_bytes = base64.b64decode(content_md5_base64)
                    md5_hex_from_s3 = md5_bytes.hex()
                    if md5_hex_from_s3 == expected_md5_hex:
                        continue
            except s3_client.exceptions.NoSuchKey:
                pass
            except KeyError:
                pass

            file_url = f'{base_url}/{filename}'
            response = requests.get(file_url)
            response.raise_for_status()
            file_content = response.content

            md5_calculated = hashlib.md5(file_content).hexdigest()
            if md5_calculated != expected_md5_hex:
                raise ValueError(f'MD5 mismatch for {filename}: expected {expected_md5_hex}, got {md5_calculated}')

            md5_bytes = bytes.fromhex(expected_md5_hex)
            content_md5_base64 = base64.b64encode(md5_bytes).decode()
            s3_client.put_object(
                Bucket=bucket,
                Key=key,
                Body=file_content,
                ContentMD5=content_md5_base64
            )

    download_task = PythonOperator(
        task_id='download_and_upload_ensembl',
        python_callable=download_and_upload_ensembl,
    )

    spark_task = SparkSubmitOperator(
        task_id='spark_process_ensembl',
        application='{{ var.value.spark_application_path }}/import-public-table.jar',
        name='etl_import_ensembl_table',
        conf={'spark.submit.deployMode': 'cluster'},
        jars='{{ var.value.spark_jars }}',
        py_files='{{ var.value.spark_py_files }}',
        driver_class_path='{{ var.value.spark_driver_class_path }}',
        packages='{{ var.value.spark_packages }}',
        total_executor_cores='{{ var.value.spark_total_executor_cores }}',
        executor_cores='{{ var.value.spark_executor_cores }}',
        executor_memory='{{ var.value.spark_executor_memory }}',
        driver_memory='{{ var.value.spark_driver_memory }}',
        num_executors='{{ var.value.spark_num_executors }}',
        verbose=True,
        application_args=[
            '--bucket', '{{ var.value.s3_bucket }}',
            '--prefix', 'raw/landing/ensembl/',
            '--table', 'ensembl_mapping',
            '--steps', 'default'
        ]
    )

    download_task >> spark_task