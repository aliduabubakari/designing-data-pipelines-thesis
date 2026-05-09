import json
import os
from datetime import datetime, timedelta
from typing import Dict, List

from airflow import DAG
from airflow.decorators import task
from airflow.exceptions import AirflowSkipException
from airflow.models.baseoperator import chain
from airflow.operators.python import BranchPythonOperator, PythonOperator
from airflow.providers.amazon.aws.hooks.s3 import S3Hook
from airflow.providers.amazon.aws.operators.s3 import S3CreateObjectOperator
from airflow.providers.amazon.aws.transfers.s3_to_redshift import S3ToRedshiftOperator
from airflow.providers.cncf.kubernetes.operators.spark_kubernetes import SparkKubernetesOperator
from airflow.providers.cncf.kubernetes.sensors.spark_kubernetes import SparkKubernetesSensor
from airflow.providers.http.hooks.http import HttpHook
from airflow.providers.http.sensors.http import HttpSensor
from airflow.utils.trigger_rule import TriggerRule

# Default arguments for the DAG
default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

# Define the DAG
with DAG(
    dag_id='Ferlab-Ste-Justine__clin-pipelines-dags__etl_import_ensembl',
    default_args=default_args,
    description='ETL pipeline for importing Ensembl genomic data from FTP to object storage and processing with Spark',
    schedule_interval=None,  # manual schedule
    start_date=datetime(2022, 1, 1),
    catchup=False,
    tags=['genomics', 'ensembl', 'etl'],
) as dag:

    # Step 1: Download Ensembl mapping files from FTP, check for new versions, and upload to object storage
    @task(task_id='download_and_upload_ensembl_files')
    def download_and_upload_ensembl_files(**kwargs) -> Dict[str, List[str]]:
        """
        Downloads Ensembl mapping files from FTP, checks for new versions, and uploads to S3.
        Returns a dictionary with lists of uploaded S3 keys for each file type.
        """
        import hashlib
        import tempfile
        from ftplib import FTP
        from pathlib import Path

        # Configuration
        ftp_host = 'ftp.ensembl.org'
        ftp_path = '/pub/current_tsv/homo_sapiens'
        s3_bucket = 'cqgc-{env}-app-datalake'.format(env=os.getenv('ENVIRONMENT', 'dev'))
        s3_prefix = 'raw/landing/ensembl/'
        file_types = ['canonical', 'ena', 'entrez', 'refseq', 'uniprot']
        base_filename = 'Homo_sapiens.GRCh38'

        # Initialize hooks
        s3_hook = S3Hook(aws_conn_id='aws_default')

        # Connect to FTP
        ftp = FTP(ftp_host)
        ftp.login()
        ftp.cwd(ftp_path)

        # List files on FTP
        ftp_files = ftp.nlst()

        # Read CHECKSUMS file
        checksums = {}
        if 'CHECKSUMS' in ftp_files:
            with tempfile.NamedTemporaryFile(mode='w+b', delete=False) as tmp:
                ftp.retrbinary('RETR CHECKSUMS', tmp.write)
                tmp_path = tmp.name
            with open(tmp_path, 'r') as f:
                for line in f:
                    if line.strip():
                        parts = line.strip().split()
                        if len(parts) >= 2:
                            checksums[parts[1]] = parts[0]
            os.unlink(tmp_path)

        uploaded_files = {ft: [] for ft in file_types}

        for file_type in file_types:
            # Find the latest version file for this type
            pattern = f'{base_filename}.*.{file_type}.tsv.gz'
            matching_files = [f for f in ftp_files if f.startswith(base_filename) and f.endswith(f'.{file_type}.tsv.gz')]
            if not matching_files:
                print(f"No files found for type {file_type}")
                continue

            # Sort by version (extract version number)
            def extract_version(filename):
                # Assuming format: Homo_sapiens.GRCh38.{version}.{type}.tsv.gz
                parts = filename.split('.')
                if len(parts) >= 3:
                    return parts[2]
                return '0'

            matching_files.sort(key=extract_version, reverse=True)
            latest_file = matching_files[0]
            version = extract_version(latest_file)

            # Construct S3 key
            s3_key = f"{s3_prefix}{base_filename}.{file_type}.tsv.gz"

            # Check if file already exists in S3 with same checksum
            remote_md5 = checksums.get(latest_file)
            if remote_md5 and s3_hook.check_for_key(s3_key, bucket_name=s3_bucket):
                # Get existing file's ETag (MD5 in S3)
                existing_obj = s3_hook.get_key(s3_key, bucket_name=s3_bucket)
                if existing_obj and existing_obj.e_tag.strip('"') == remote_md5:
                    print(f"File {latest_file} already exists in S3 with matching checksum. Skipping download.")
                    uploaded_files[file_type].append(s3_key)
                    continue

            # Download file
            with tempfile.NamedTemporaryFile(suffix='.tsv.gz', delete=False) as tmp:
                local_path = tmp.name
                ftp.retrbinary(f'RETR {latest_file}', tmp.write)

            # Verify checksum if available
            if remote_md5:
                with open(local_path, 'rb') as f:
                    local_md5 = hashlib.md5(f.read()).hexdigest()
                if local_md5 != remote_md5:
                    os.unlink(local_path)
                    raise ValueError(f"Checksum mismatch for {latest_file}. Local: {local_md5}, Remote: {remote_md5}")

            # Upload to S3
            s3_hook.load_file(
                filename=local_path,
                key=s3_key,
                bucket_name=s3_bucket,
                replace=True
            )
            print(f"Uploaded {latest_file} to s3://{s3_bucket}/{s3_key}")
            uploaded_files[file_type].append(s3_key)

            # Cleanup
            os.unlink(local_path)

        ftp.quit()
        return uploaded_files

    # Step 2: Process Ensembl mapping files with Spark and load into structured table
    spark_job = SparkKubernetesOperator(
        task_id='process_ensembl_with_spark',
        application_file='spark_ensembl_import.yaml',
        kubernetes_conn_id='kubernetes_default',
        do_xcom_push=True,
    )

    spark_sensor = SparkKubernetesSensor(
        task_id='monitor_spark_job',
        application_name="{{ task_instance.xcom_pull(task_ids='process_ensembl_with_spark')['metadata']['name'] }}",
        kubernetes_conn_id='kubernetes_default',
    )

    # Define dependencies
    download_task = download_and_upload_ensembl_files()
    download_task >> spark_job >> spark_sensor