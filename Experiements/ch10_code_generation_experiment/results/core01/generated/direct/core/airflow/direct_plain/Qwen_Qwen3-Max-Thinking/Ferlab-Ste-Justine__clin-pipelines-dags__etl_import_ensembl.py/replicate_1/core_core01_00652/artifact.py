from datetime import datetime
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.cncf.kubernetes.operators.spark_kubernetes import SparkKubernetesOperator
from airflow.models import Variable
import requests
import os
import hashlib
import tempfile
import logging

# Default arguments for the DAG
default_args = {
    'owner': 'ferlab',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 0,
}

# Retrieve environment from Airflow Variable or default to 'dev'
ENV = Variable.get("ENV", default_var="dev")
S3_BUCKET = f"cqgc-{ENV}-app-datalake"
S3_PREFIX = "raw/landing/ensembl"
ENSEMBL_FTP_BASE = "http://ftp.ensembl.org/pub/current_tsv/homo_sapiens"

# List of file types to process
FILE_TYPES = ["canonical", "ena", "entrez", "refseq", "uniprot"]


def download_and_upload_ensembl_files(**context):
    """
    Download Ensembl mapping files and checksums from FTP,
    verify checksums, and upload to S3 if new versions exist.
    """
    import boto3

    s3_client = boto3.client('s3')
    checksums_url = f"{ENSEMBL_FTP_BASE}/CHECKSUMS"
    checksums_response = requests.get(checksums_url)
    checksums_response.raise_for_status()
    checksum_lines = checksums_response.text.strip().split('\n')
    checksum_dict = {}
    for line in checksum_lines:
        parts = line.strip().split()
        if len(parts) == 2:
            md5, filename = parts
            checksum_dict[filename] = md5

    for file_type in FILE_TYPES:
        filename = f"Homo_sapiens.GRCh38.{file_type}.tsv.gz"
        file_url = f"{ENSEMBL_FTP_BASE}/{filename}"
        s3_key = f"{S3_PREFIX}/{filename}"

        # Check if file already exists in S3
        try:
            s3_client.head_object(Bucket=S3_BUCKET, Key=s3_key)
            logging.info(f"File {s3_key} already exists in S3. Skipping.")
            continue
        except s3_client.exceptions.ClientError as e:
            if e.response['Error']['Code'] != '404':
                raise

        # Download file
        response = requests.get(file_url, stream=True)
        response.raise_for_status()

        # Compute MD5
        md5_hash = hashlib.md5()
        with tempfile.NamedTemporaryFile(delete=False) as tmp_file:
            for chunk in response.iter_content(chunk_size=8192):
                md5_hash.update(chunk)
                tmp_file.write(chunk)
            tmp_file_path = tmp_file.name

        computed_md5 = md5_hash.hexdigest()
        expected_md5 = checksum_dict.get(filename)
        if expected_md5 and computed_md5 != expected_md5:
            os.remove(tmp_file_path)
            raise ValueError(f"MD5 mismatch for {filename}: expected {expected_md5}, got {computed_md5}")

        # Upload to S3
        with open(tmp_file_path, 'rb') as data:
            s3_client.upload_fileobj(data, S3_BUCKET, s3_key)
        os.remove(tmp_file_path)
        logging.info(f"Uploaded {filename} to s3://{S3_BUCKET}/{s3_key}")


with DAG(
    dag_id='etl_import_ensembl',
    default_args=default_args,
    description='ETL pipeline for importing Ensembl genomic data from FTP to object storage and processing with Spark',
    schedule_interval=None,
    start_date=datetime(2022, 1, 1),
    catchup=False,
    tags=['genomics', 'ensembl', 'etl'],
) as dag:

    download_files_task = PythonOperator(
        task_id='download_and_upload_ensembl_files',
        python_callable=download_and_upload_ensembl_files,
    )

    process_with_spark_task = SparkKubernetesOperator(
        task_id='process_ensembl_mapping_with_spark',
        application_file="spark-etl-import-ensembl.yaml",
        do_xcom_push=True,
        params={
            "spark_class": "bio.ferlab.datalake.spark3.publictables.ImportPublicTable",
            "table_name": "ensembl_mapping",
            "steps": "default",
            "app_name": "etl_import_ensembl_table",
            "s3_bucket": S3_BUCKET,
            "s3_prefix": S3_PREFIX,
        },
    )

    download_files_task >> process_with_spark_task