import os
from datetime import datetime, timedelta
from typing import List, Dict, Any

from airflow import DAG
from airflow.operators.python import PythonOperator, BranchPythonOperator
from airflow.operators.dummy import DummyOperator
from airflow.providers.amazon.aws.operators.s3 import S3CreateObjectOperator
from airflow.providers.amazon.aws.transfers.http_to_s3 import HttpToS3Operator
from airflow.providers.cncf.kubernetes.operators.spark_kubernetes import SparkKubernetesOperator
from airflow.providers.cncf.kubernetes.sensors.spark_kubernetes import SparkKubernetesSensor
from airflow.providers.http.sensors.http import HttpSensor
from airflow.utils.trigger_rule import TriggerRule

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

def check_new_version(**context) -> str:
    """
    Check if new Ensembl version is available by comparing with existing files in S3.
    Returns 'download_files' if new version exists, else 'skip_download'.
    """
    import boto3
    from botocore.exceptions import ClientError
    
    # This is a simplified version check - in production you'd implement
    # actual version comparison logic
    bucket_name = 'cqgc-prod-app-datalake'
    prefix = 'raw/landing/ensembl/'
    
    s3_client = boto3.client('s3')
    
    try:
        # Check if any files exist in the prefix
        response = s3_client.list_objects_v2(
            Bucket=bucket_name,
            Prefix=prefix,
            MaxKeys=1
        )
        
        if 'Contents' in response:
            # Files exist - check if we need to update
            # In a real implementation, you'd compare versions/timestamps
            # For now, we'll always download to ensure fresh data
            return 'download_files'
        else:
            # No files exist, need to download
            return 'download_files'
            
    except ClientError as e:
        # If bucket doesn't exist or other error, proceed with download
        return 'download_files'

def download_ensembl_files(**context) -> None:
    """
    Download Ensembl mapping files from FTP and upload to S3.
    """
    import ftplib
    import boto3
    import tempfile
    import hashlib
    from pathlib import Path
    
    # Configuration
    ftp_host = 'ftp.ensembl.org'
    ftp_path = '/pub/current_tsv/homo_sapiens/'
    bucket_name = 'cqgc-prod-app-datalake'
    s3_prefix = 'raw/landing/ensembl/'
    
    file_types = ['canonical', 'ena', 'entrez', 'refseq', 'uniprot']
    
    # Connect to FTP
    ftp = ftplib.FTP(ftp_host)
    ftp.login()
    ftp.cwd(ftp_path)
    
    # List files on FTP
    ftp_files = ftp.nlst()
    
    # Initialize S3 client
    s3_client = boto3.client('s3')
    
    # Download checksums file first
    checksum_file = 'CHECKSUMS'
    if checksum_file in ftp_files:
        with tempfile.NamedTemporaryFile(delete=False) as tmp_file:
            ftp.retrbinary(f'RETR {checksum_file}', tmp_file.write)
            tmp_path = tmp_file.name
        
        # Upload checksums to S3
        s3_key = f'{s3_prefix}{checksum_file}'
        s3_client.upload_file(tmp_path, bucket_name, s3_key)
        os.unlink(tmp_path)
    
    # Download and upload each mapping file
    for file_type in file_types:
        pattern = f'Homo_sapiens.GRCh38.*.{file_type}.tsv.gz'
        matching_files = [f for f in ftp_files if pattern in f]
        
        if matching_files:
            # Take the first matching file (should be only one)
            ftp_filename = matching_files[0]
            
            with tempfile.NamedTemporaryFile(delete=False) as tmp_file:
                ftp.retrbinary(f'RETR {ftp_filename}', tmp_file.write)
                tmp_path = tmp_file.name
            
            # Upload to S3 with simplified filename
            s3_filename = f'Homo_sapiens.GRCh38.{file_type}.tsv.gz'
            s3_key = f'{s3_prefix}{s3_filename}'
            s3_client.upload_file(tmp_path, bucket_name, s3_key)
            
            os.unlink(tmp_path)
    
    ftp.quit()

with DAG(
    dag_id='Ferlab-Ste-Justine__clin-pipelines-dags__etl_import_ensembl',
    description='ETL pipeline for importing Ensembl genomic data from FTP to object storage and processing with Spark',
    default_args=default_args,
    schedule_interval=None,
    start_date=datetime(2022, 1, 1),
    catchup=False,
    tags=['genomics', 'ensembl', 'etl'],
) as dag:
    
    # Start task
    start = DummyOperator(task_id='start')
    
    # Check for new version
    check_version = BranchPythonOperator(
        task_id='check_new_version',
        python_callable=check_new_version,
        provide_context=True,
    )
    
    # Skip download branch
    skip_download = DummyOperator(task_id='skip_download')
    
    # Download files branch
    download_files = PythonOperator(
        task_id='download_ensembl_files',
        python_callable=download_ensembl_files,
        provide_context=True,
    )
    
    # Join after branching
    join_branch = DummyOperator(
        task_id='join_branch',
        trigger_rule=TriggerRule.NONE_FAILED_MIN_ONE_SUCCESS,
    )
    
    # Process with Spark
    spark_job = SparkKubernetesOperator(
        task_id='process_ensembl_with_spark',
        application_file={
            "apiVersion": "sparkoperator.k8s.io/v1beta2",
            "kind": "SparkApplication",
            "metadata": {
                "name": "etl-import-ensembl-{{ ts_nodash }}",
                "namespace": "etl"
            },
            "spec": {
                "type": "Scala",
                "mode": "cluster",
                "image": "public.ecr.aws/ferlab/cqgc/spark:3.3.1",
                "imagePullPolicy": "Always",
                "mainClass": "bio.ferlab.datalake.spark3.publictables.ImportPublicTable",
                "mainApplicationFile": "local:///app/jars/datalake.jar",
                "sparkVersion": "3.3.1",
                "arguments": [
                    "--config", "config-etl-large",
                    "--steps", "default",
                    "--table-name", "ensembl_mapping"
                ],
                "sparkConf": {
                    "spark.app.name": "etl_import_ensembl_table",
                    "spark.driver.cores": "2",
                    "spark.driver.memory": "4G",
                    "spark.executor.cores": "4",
                    "spark.executor.memory": "8G",
                    "spark.executor.instances": "4",
                    "spark.dynamicAllocation.enabled": "false"
                },
                "hadoopConf": {
                    "fs.s3a.access.key": "{{ conn.cqgc_s3.login }}",
                    "fs.s3a.secret.key": "{{ conn.cqgc_s3.password }}",
                    "fs.s3a.endpoint": "{{ conn.cqgc_s3.host }}",
                    "fs.s3a.path.style.access": "true"
                },
                "restartPolicy": {
                    "type": "Never"
                },
                "driver": {
                    "cores": 2,
                    "memory": "4G",
                    "serviceAccount": "spark"
                },
                "executor": {
                    "cores": 4,
                    "memory": "8G",
                    "instances": 4
                }
            }
        },
        namespace="etl",
        kubernetes_conn_id="k8s_etl",
        do_xcom_push=True,
    )
    
    # Monitor Spark job
    monitor_spark = SparkKubernetesSensor(
        task_id='monitor_spark_job',
        application_name="etl-import-ensembl-{{ ts_nodash }}",
        namespace="etl",
        kubernetes_conn_id="k8s_etl",
        attach_log=True,
    )
    
    # End task
    end = DummyOperator(task_id='end')
    
    # Define dependencies
    start >> check_version
    check_version >> [skip_download, download_files]
    [skip_download, download_files] >> join_branch
    join_branch >> spark_job >> monitor_spark >> end