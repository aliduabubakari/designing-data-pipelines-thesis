"""
ETL pipeline for importing Ensembl genomic data from FTP to object storage and processing with Spark.
Pipeline ID: Ferlab-Ste-Justine__clin-pipelines-dags__etl_import_ensembl.py
"""

from datetime import datetime, timedelta
import os
import tempfile
import ftplib
import re
import logging
from typing import Dict, List, Optional

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.cncf.kubernetes.operators.kubernetes_pod import KubernetesPodOperator
from airflow.providers.amazon.aws.hooks.s3 import S3Hook

# Configuration constants
ENSEMBL_FTP_HOST = "ftp.ensembl.org"
ENSEMBL_FTP_PATH = "/pub/current_tsv/homo_sapiens"
S3_CONN_ID = "aws_default"
S3_BUCKET = "cqgc-prod-app-datalake"
S3_PREFIX = "raw/landing/ensembl/"
FILE_TYPES = ["canonical", "ena", "entrez", "refseq", "uniprot"]
SPARK_CLASS = "bio.ferlab.datalake.spark3.publictables.ImportPublicTable"
SPARK_CONFIG = "config-etl-large"
TABLE_NAME = "ensembl_mapping"
APP_NAME = "etl_import_ensembl_table"
KUBERNETES_NAMESPACE = "default"
SPARK_IMAGE = "spark:3.3.0"

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'start_date': datetime(2022, 1, 1),
    'retries': 2,
    'retry_delay': timedelta(minutes=5),
    'email_on_failure': False,
    'email_on_retry': False,
}


def download_ensembl_files(**context) -> Dict:
    """
    Download Ensembl mapping files from FTP, check for new versions,
    and upload to S3 object storage.
    
    Downloads files:
    - Homo_sapiens.GRCh38.{version}.canonical.tsv.gz
    - Homo_sapiens.GRCh38.{version}.ena.tsv.gz
    - Homo_sapiens.GRCh38.{version}.entrez.tsv.gz
    - Homo_sapiens.GRCh38.{version}.refseq.tsv.gz
    - Homo_sapiens.GRCh38.{version}.uniprot.tsv.gz
    - CHECKSUMS
    
    Uploads to: raw/landing/ensembl/Homo_sapiens.GRCh38.{type}.tsv.gz
    """
    s3_hook = S3Hook(aws_conn_id=S3_CONN_ID)
    
    ftp: Optional[ftplib.FTP] = None
    version: Optional[str] = None
    
    try:
        # Connect to Ensembl FTP
        ftp = ftplib.FTP(ENSEMBL_FTP_HOST)
        ftp.login()
        ftp.cwd(ENSEMBL_FTP_PATH.lstrip('/'))
        logging.info(f"Connected to FTP: {ENSEMBL_FTP_HOST}{ENSEMBL_FTP_PATH}")
        
        with tempfile.TemporaryDirectory() as tmp_dir:
            # Download CHECKSUMS file for verification
            checksums_path = os.path.join(tmp_dir, "CHECKSUMS")
            try:
                with open(checksums_path, 'wb') as f:
                    ftp.retrbinary('RETR CHECKSUMS', f.write)
                logging.info("Downloaded CHECKSUMS file")
            except ftplib.error_perm as e:
                logging.warning(f"Could not download CHECKSUMS: {e}")
            
            # List available files and detect version
            files: List[str] = []
            ftp.retrlines('NLST', files.append)
            
            for filename in files:
                match = re.search(r'Homo_sapiens\.GRCh38\.(\d+)', filename)
                if match:
                    version = match.group(1)
                    break
            
            if not version:
                raise ValueError("Could not determine Ensembl version from FTP files")
            
            logging.info(f"Detected Ensembl version: {version}")
            context['ti'].xcom_push(key='ensembl_version', value=version)
            
            # Download and upload each file type
            for file_type in FILE_TYPES:
                source_filename = f"Homo_sapiens.GRCh38.{version}.{file_type}.tsv.gz"
                local_path = os.path.join(tmp_dir, source_filename)
                
                try:
                    with open(local_path, 'wb') as f:
                        ftp.retrbinary(f'RETR {source_filename}', f.write)
                    logging.info(f"Downloaded {source_filename}")
                except ftplib.error_perm as e:
                    logging.warning(f"Could not download {source_filename}: {e}")
                    continue
                
                # Upload to S3 with standardized name (without version)
                s3_key = f"{S3_PREFIX}Homo_sapiens.GRCh38.{file_type}.tsv.gz"
                s3_hook.load_file(
                    filename=local_path,
                    key=s3_key,
                    bucket_name=S3_BUCKET,
                    replace=True
                )
                logging.info(f"Uploaded to s3://{S3_BUCKET}/{s3_key}")
            
            # Upload CHECKSUMS to S3
            if os.path.exists(checksums_path):
                s3_key_checksums = f"{S3_PREFIX}CHECKSUMS"
                s3_hook.load_file(
                    filename=checksums_path,
                    key=s3_key_checksums,
                    bucket_name=S3_BUCKET,
                    replace=True
                )
                logging.info(f"Uploaded CHECKSUMS to s3://{S3_BUCKET}/{s3_key_checksums}")
    
    finally:
        if ftp:
            ftp.quit()
            logging.info("FTP connection closed")
    
    return {
        "version": version,
        "bucket": S3_BUCKET,
        "prefix": S3_PREFIX,
        "file_types": FILE_TYPES
    }


with DAG(
    dag_id='etl_import_ensembl',
    default_args=default_args,
    schedule_interval=None,
    catchup=False,
    description='ETL pipeline for importing Ensembl genomic data from FTP to object storage and processing with Spark',
    tags=['genomics', 'etl', 'ensembl', 'ferlab'],
) as dag:
    
    # Step 1: Download Ensembl mapping files from FTP and upload to S3
    download_files_task = PythonOperator(
        task_id='download_ensembl_files',
        python_callable=download_ensembl_files,
        doc_md="""
        Download Ensembl mapping files from FTP, check for new versions,
        and upload to object storage.
        
        Downloads files from: http://ftp.ensembl.org/pub/current_tsv/homo_sapiens
        Uploads to: s3://cqgc-{env}-app-datalake/raw/landing/ensembl/
        """,
    )
    
    # Step 2: Process Ensembl mapping files with Spark and load into structured table
    process_table_task = KubernetesPodOperator(
        task_id='process_ensembl_table',
        name='etl-import-ensembl-table',
        namespace=KUBERNETES_NAMESPACE,
        image=SPARK_IMAGE,
        cmds=[
            'spark-submit',
            '--class', SPARK_CLASS,
            '--master', 'k8s://https://kubernetes.default.svc',
            '--deploy-mode', 'cluster',
            '--conf', f'spark.kubernetes.container.image={SPARK_IMAGE}',
            '--conf', 'spark.kubernetes.namespace=default',
            '--conf', 'spark.executor.instances=2',
            '--conf', 'spark.executor.memory=4g',
            '--conf', 'spark.driver.memory=2g',
            '--conf', f'spark.app.name={APP_NAME}',
            '--conf', 'spark.hadoop.fs.s3a.impl=org.apache.hadoop.fs.s3a.S3AFileSystem',
            'local:///opt/spark/work-dir/datalake-spark.jar',
            '--table-name', TABLE_NAME,
            '--steps', 'default',
            '--input-path', f's3a://{S3_BUCKET}/{S3_PREFIX}',
            '--app-name', APP_NAME,
        ],
        in_cluster=True,
        get_logs=True,
        startup_timeout_seconds=300,
        doc_md="""
        Process Ensembl mapping files with Spark and load into structured table.
        
        Spark class: bio.ferlab.datalake.spark3.publictables.ImportPublicTable
        Input: s3://cqgc-{env}-app-datalake/raw/landing/ensembl/
        Output table: ensembl_mapping
        """,
    )
    
    # Define task dependencies: file -> table
    download_files_task >> process_table_task