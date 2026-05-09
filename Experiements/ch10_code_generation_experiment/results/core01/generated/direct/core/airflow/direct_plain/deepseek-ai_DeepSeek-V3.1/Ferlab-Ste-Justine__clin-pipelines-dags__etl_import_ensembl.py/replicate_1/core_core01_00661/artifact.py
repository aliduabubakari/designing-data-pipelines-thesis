import os
from datetime import datetime
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.empty import EmptyOperator
from airflow.providers.amazon.aws.operators.s3 import S3Hook
from airflow.providers.apache.spark.operators.spark_submit import SparkSubmitOperator
import requests
import hashlib

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'start_date': datetime(2022, 1, 1),
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
}

def download_and_upload_ensembl_files(**kwargs):
    base_url = "http://ftp.ensembl.org/pub/current_tsv/homo_sapiens"
    types = ['canonical', 'ena', 'entrez', 'refseq', 'uniprot']
    s3_hook = S3Hook(aws_conn_id='aws_default')
    bucket_name = 'cqgc-app-datalake'
    s3_prefix = 'raw/landing/ensembl/'
    
    # Download checksums
    checksums_url = f"{base_url}/CHECKSUMS"
    checksums_response = requests.get(checksums_url)
    checksums_content = checksums_response.text
    
    for file_type in types:
        filename = f"Homo_sapiens.GRCh38.current.{file_type}.tsv.gz"
        file_url = f"{base_url}/{filename}"
        
        # Download file
        response = requests.get(file_url, stream=True)
        if response.status_code == 200:
            local_file_path = f"/tmp/{filename}"
            with open(local_file_path, 'wb') as f:
                for chunk in response.iter_content(chunk_size=8192):
                    f.write(chunk)
            
            # Verify checksum if available
            expected_md5 = None
            for line in checksums_content.split('\n'):
                if filename in line:
                    parts = line.split()
                    if len(parts) >= 1:
                        expected_md5 = parts[0]
                        break
            
            if expected_md5:
                with open(local_file_path, 'rb') as f:
                    file_md5 = hashlib.md5(f.read()).hexdigest()
                if file_md5 != expected_md5:
                    raise ValueError(f"Checksum mismatch for {filename}")
            
            # Upload to S3
            s3_key = f"{s3_prefix}{filename}"
            s3_hook.load_file(
                filename=local_file_path,
                key=s3_key,
                bucket_name=bucket_name,
                replace=True
            )
            
            # Clean up local file
            os.remove(local_file_path)
        else:
            raise Exception(f"Failed to download {file_url}: {response.status_code}")

with DAG(
    'etl_import_ensembl',
    default_args=default_args,
    description='ETL pipeline for importing Ensembl genomic data',
    schedule_interval=None,
    catchup=False,
    tags=['genomics', 'ensembl', 'etl'],
) as dag:

    start = EmptyOperator(task_id='start')
    
    download_and_upload_task = PythonOperator(
        task_id='download_and_upload_ensembl_files',
        python_callable=download_and_upload_ensembl_files,
        provide_context=True,
    )
    
    spark_process_task = SparkSubmitOperator(
        task_id='process_ensembl_mapping_with_spark',
        application='path/to/spark/job.py',  # Replace with actual Spark application path
        conn_id='spark_default',
        application_args=[
            '--table-name', 'ensembl_mapping',
            '--steps', 'default'
        ],
        conf={
            'spark.executor.memory': '8g',
            'spark.executor.cores': '4',
            'spark.driver.memory': '4g',
            'spark.sql.shuffle.partitions': '100'
        },
        name='etl_import_ensembl_table',
        verbose=True
    )
    
    end = EmptyOperator(task_id='end')
    
    start >> download_and_upload_task >> spark_process_task >> end