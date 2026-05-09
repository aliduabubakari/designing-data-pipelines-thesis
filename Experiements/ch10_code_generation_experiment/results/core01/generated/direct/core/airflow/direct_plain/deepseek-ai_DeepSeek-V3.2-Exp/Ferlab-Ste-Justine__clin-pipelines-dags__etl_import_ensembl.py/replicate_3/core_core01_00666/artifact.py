import datetime
import os
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.amazon.aws.operators.s3 import S3CreateObjectOperator
from airflow.providers.http.sensors.http import HttpSensor
from airflow.providers.http.operators.http import SimpleHttpOperator
from airflow.providers.cncf.kubernetes.operators.spark_kubernetes import SparkKubernetesOperator
from airflow.providers.cncf.kubernetes.sensors.spark_kubernetes import SparkKubernetesSensor
from airflow.models.baseoperator import chain
import requests
import hashlib

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'start_date': datetime.datetime(2022, 1, 1),
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': datetime.timedelta(minutes=5),
}

def download_and_upload_ensembl_files(**context):
    base_url = "http://ftp.ensembl.org/pub/current_tsv/homo_sapiens/"
    types = ['canonical', 'ena', 'entrez', 'refseq', 'uniprot']
    bucket_name = "cqgc-{env}-app-datalake"
    bucket_prefix = "raw/landing/ensembl/"
    
    # Fetch checksums
    checksum_url = base_url + "CHECKSUMS"
    response = requests.get(checksum_url)
    checksum_lines = response.text.split('\n')
    checksum_dict = {}
    for line in checksum_lines:
        if line.strip():
            parts = line.strip().split()
            if len(parts) >= 2:
                filename = parts[-1]
                checksum = parts[0]
                checksum_dict[filename] = checksum
    
    downloaded_files = []
    for file_type in types:
        filename = f"Homo_sapiens.GRCh38.{{version}}.{file_type}.tsv.gz"
        # In a real scenario, we would parse version from checksum file or directory listing
        # For simplicity, we assume a placeholder {version}
        # We'll use a generic pattern to find the actual file
        # This is a simplified implementation
        actual_filename = None
        for key in checksum_dict.keys():
            if file_type in key and key.endswith('.tsv.gz'):
                actual_filename = key
                break
        
        if not actual_filename:
            raise ValueError(f"Could not find file for type {file_type}")
        
        file_url = base_url + actual_filename
        local_path = f"/tmp/{actual_filename}"
        
        # Download file
        response = requests.get(file_url, stream=True)
        with open(local_path, 'wb') as f:
            for chunk in response.iter_content(chunk_size=8192):
                f.write(chunk)
        
        # Verify checksum
        with open(local_path, 'rb') as f:
            file_hash = hashlib.md5(f.read()).hexdigest()
        
        if file_hash != checksum_dict.get(actual_filename, ''):
            raise ValueError(f"Checksum mismatch for {actual_filename}")
        
        # Upload to S3
        from airflow.providers.amazon.aws.hooks.s3 import S3Hook
        s3_hook = S3Hook(aws_conn_id='aws_default')
        s3_key = bucket_prefix + actual_filename
        s3_hook.load_file(
            filename=local_path,
            key=s3_key,
            bucket_name=bucket_name,
            replace=True
        )
        
        downloaded_files.append({
            'type': file_type,
            's3_key': s3_key,
            'filename': actual_filename
        })
        
        # Clean up local file
        os.remove(local_path)
    
    # Push file info to XCom for downstream tasks
    context['ti'].xcom_push(key='downloaded_files', value=downloaded_files)
    return downloaded_files

with DAG(
    dag_id='Ferlab-Ste-Justine__clin-pipelines-dags__etl_import_ensembl',
    default_args=default_args,
    description='ETL pipeline for importing Ensembl genomic data from FTP to object storage and processing with Spark',
    schedule_interval=None,
    catchup=False,
    tags=['genomics', 'etl', 'ensembl'],
) as dag:
    
    # Step 1: Check if Ensembl FTP is available
    check_ftp_available = HttpSensor(
        task_id='check_ftp_available',
        http_conn_id='ensembl_ftp',
        endpoint='pub/current_tsv/homo_sapiens/',
        response_check=lambda response: response.status_code == 200,
        mode='poke',
        timeout=300,
        poke_interval=30,
    )
    
    # Step 2: Download and upload Ensembl files
    download_upload_files = PythonOperator(
        task_id='download_and_upload_ensembl_files',
        python_callable=download_and_upload_ensembl_files,
    )
    
    # Step 3: Process with Spark
    spark_process = SparkKubernetesOperator(
        task_id='spark_process_ensembl_mapping',
        application_file='spark_ensembl_import.yaml',
        kubernetes_conn_id='kubernetes_default',
        do_xcom_push=True,
    )
    
    # Step 4: Monitor Spark job
    spark_monitor = SparkKubernetesSensor(
        task_id='spark_monitor_ensembl_mapping',
        application_name="{{ task_instance.xcom_pull(task_ids='spark_process_ensembl_mapping')['metadata']['name'] }}",
        kubernetes_conn_id='kubernetes_default',
        attach_log=True,
    )
    
    # Set dependencies
    chain(
        check_ftp_available,
        download_upload_files,
        spark_process,
        spark_monitor
    )