from datetime import datetime
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.cncf.kubernetes.operators.spark_kubernetes import SparkKubernetesOperator
from airflow.providers.amazon.aws.hooks.s3 import S3Hook
import requests
import os
import hashlib
import tempfile
import logging

default_args = {
    'owner': 'ferlab',
    'start_date': datetime(2022, 1, 1),
    'retries': 0,
}

def download_and_upload_ensembl_files(**context):
    """
    Download Ensembl mapping files from FTP, verify checksums, and upload to S3.
    """
    base_url = "http://ftp.ensembl.org/pub/current_tsv/homo_sapiens"
    checksums_url = f"{base_url}/CHECKSUMS"
    file_types = ["canonical", "ena", "entrez", "refseq", "uniprot"]
    s3_bucket = "cqgc-{env}-app-datalake".format(env=os.getenv("ENV", "dev"))
    s3_prefix = "raw/landing/ensembl"

    # Create S3 hook
    s3_hook = S3Hook(aws_conn_id='aws_default')

    # Download CHECKSUMS file
    checksums_response = requests.get(checksums_url)
    checksums_response.raise_for_status()
    checksum_lines = checksums_response.text.strip().split('\n')
    checksum_dict = {}
    for line in checksum_lines:
        parts = line.split()
        if len(parts) == 2:
            checksum_dict[parts[1]] = parts[0]

    for file_type in file_types:
        filename = f"Homo_sapiens.GRCh38.{file_type}.tsv.gz"
        file_url = f"{base_url}/{filename}"
        logging.info(f"Processing {filename}")

        # Download file
        response = requests.get(file_url, stream=True)
        response.raise_for_status()

        with tempfile.NamedTemporaryFile(delete=False) as tmp_file:
            for chunk in response.iter_content(chunk_size=8192):
                tmp_file.write(chunk)
            tmp_file_path = tmp_file.name

        # Verify checksum
        if filename in checksum_dict:
            with open(tmp_file_path, 'rb') as f:
                file_hash = hashlib.md5()
                for chunk in iter(lambda: f.read(4096), b""):
                    file_hash.update(chunk)
                computed_md5 = file_hash.hexdigest()
                expected_md5 = checksum_dict[filename]
                if computed_md5 != expected_md5:
                    os.unlink(tmp_file_path)
                    raise ValueError(f"Checksum mismatch for {filename}: expected {expected_md5}, got {computed_md5}")
        else:
            logging.warning(f"No checksum found for {filename}")

        # Upload to S3
        s3_key = f"{s3_prefix}/{filename}"
        s3_hook.load_file(
            filename=tmp_file_path,
            key=s3_key,
            bucket_name=s3_bucket,
            replace=True
        )
        os.unlink(tmp_file_path)
        logging.info(f"Uploaded {filename} to s3://{s3_bucket}/{s3_key}")

with DAG(
    dag_id='etl_import_ensembl',
    default_args=default_args,
    schedule_interval=None,
    catchup=False,
    tags=['genomics', 'ensembl', 'etl']
) as dag:

    download_files_task = PythonOperator(
        task_id='download_and_upload_ensembl_files',
        python_callable=download_and_upload_ensembl_files,
        provide_context=True
    )

    process_with_spark_task = SparkKubernetesOperator(
        task_id='process_ensembl_mapping_with_spark',
        application_file="spark-etl-import-ensembl.yaml",
        do_xcom_push=True,
        namespace="spark",
        kubernetes_conn_id="kubernetes_default"
    )

    # Alternatively, if using templated Spark application YAML inline:
    # But since we can't embed YAML easily, we assume a pre-defined manifest
    # Or use SparkSubmitOperator if preferred. However, per mechanism "spark_job",
    # and given Kubernetes context, SparkKubernetesOperator is appropriate.

    download_files_task >> process_with_spark_task