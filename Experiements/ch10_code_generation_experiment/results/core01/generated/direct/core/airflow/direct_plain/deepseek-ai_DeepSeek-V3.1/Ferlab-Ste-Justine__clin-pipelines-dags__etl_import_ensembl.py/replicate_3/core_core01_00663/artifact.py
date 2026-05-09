from datetime import datetime
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.amazon.aws.transfers.s3 import S3Hook
from airflow.providers.apache.spark.operators.spark_submit import SparkSubmitOperator
from airflow.sensors.filesystem import FileSensor
import requests
import os
import hashlib

default_args = {
    'owner': 'airflow',
    'start_date': datetime(2022, 1, 1),
    'retries': 1,
}

def download_ensembl_files(**kwargs):
    base_url = "http://ftp.ensembl.org/pub/current_tsv/homo_sapiens/"
    types = ['canonical', 'ena', 'entrez', 'refseq', 'uniprot']
    local_dir = "/tmp/ensembl_downloads"
    os.makedirs(local_dir, exist_ok=True)
    
    # Download CHECKSUMS file
    checksums_url = base_url + "CHECKSUMS"
    checksums_path = os.path.join(local_dir, "CHECKSUMS")
    response = requests.get(checksums_url)
    with open(checksums_path, 'wb') as f:
        f.write(response.content)
    
    # Read checksums to verify files
    checksums = {}
    with open(checksums_path, 'r') as f:
        for line in f:
            parts = line.strip().split()
            if len(parts) >= 2:
                checksums[parts[1]] = parts[0]
    
    downloaded_files = []
    for file_type in types:
        filename = f"Homo_sapiens.GRCh38.{{version}}.{file_type}.tsv.gz"
        file_url = base_url + filename
        local_path = os.path.join(local_dir, filename)
        
        # Download file
        response = requests.get(file_url)
        with open(local_path, 'wb') as f:
            f.write(response.content)
        
        # Verify checksum
        with open(local_path, 'rb') as f:
            file_hash = hashlib.md5(f.read()).hexdigest()
        expected_hash = checksums.get(filename)
        if expected_hash and file_hash == expected_hash:
            downloaded_files.append(local_path)
        else:
            raise ValueError(f"Checksum mismatch for {filename}")
    
    return downloaded_files

def upload_to_s3(**kwargs):
    ti = kwargs['ti']
    downloaded_files = ti.xcom_pull(task_ids='download_ensembl_files')
    s3_hook = S3Hook(aws_conn_id='aws_default')
    bucket_name = 'cqgc-{env}-app-datalake'
    
    uploaded_keys = []
    for local_path in downloaded_files:
        filename = os.path.basename(local_path)
        s3_key = f"raw/landing/ensembl/{filename}"
        s3_hook.load_file(
            filename=local_path,
            key=s3_key,
            bucket_name=bucket_name,
            replace=True
        )
        uploaded_keys.append(s3_key)
    
    return uploaded_keys

with DAG(
    dag_id='etl_import_ensembl',
    default_args=default_args,
    schedule_interval=None,
    catchup=False,
    tags=['genomics', 'ensembl', 'etl'],
) as dag:

    download_task = PythonOperator(
        task_id='download_ensembl_files',
        python_callable=download_ensembl_files,
        provide_context=True,
    )

    upload_task = PythonOperator(
        task_id='upload_to_s3',
        python_callable=upload_to_s3,
        provide_context=True,
    )

    process_with_spark = SparkSubmitOperator(
        task_id='process_ensembl_mapping',
        application='bio.ferlab.datalake.spark3.publictables.ImportPublicTable',
        name='etl_import_ensembl_table',
        conn_id='spark_default',
        conf={'spark.config': 'config-etl-large'},
        application_args=['--table_name', 'ensembl_mapping', '--steps', 'default'],
        jars='/path/to/required/jars',  # Update with actual jar path if needed
    )

    download_task >> upload_task >> process_with_spark