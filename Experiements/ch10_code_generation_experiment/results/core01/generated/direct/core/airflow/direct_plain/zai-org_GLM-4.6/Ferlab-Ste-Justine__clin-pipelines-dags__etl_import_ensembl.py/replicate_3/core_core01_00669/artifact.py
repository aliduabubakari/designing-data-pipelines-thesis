from __future__ import annotations

import os
import ftplib
import hashlib
from datetime import datetime
from typing import List, Tuple

import boto3
from airflow.models.dag import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.apache.spark.operators.spark_submit import SparkSubmitOperator
from airflow.utils.task_group import TaskGroup

default_args = {
    "owner": "airflow",
    "depends_on_past": False,
    "start_date": datetime(2022, 1, 1),
    "retries": 1,
    "retry_delay": 300,
}

with DAG(
    dag_id="etl_import_ensembl",
    default_args=default_args,
    schedule_interval=None,
    catchup=False,
    tags=["genomics", "etl", "ensembl"],
    description="ETL pipeline for importing Ensembl genomic data from FTP to object storage and processing with Spark",
) as dag:
    
    # Configuration
    ENSEMBL_FTP_HOST = "ftp.ensembl.org"
    ENSEMBL_FTP_PATH = "/pub/current_tsv/homo_sapiens"
    S3_BUCKET = os.getenv("S3_BUCKET", "cqgc-dev-app-datalake")
    S3_PREFIX = "raw/landing/ensembl"
    FILE_TYPES = ["canonical", "ena", "entrez", "refseq", "uniprot"]
    
    def download_and_upload_ensembl_files(**context) -> List[str]:
        """Download Ensembl mapping files from FTP, verify checksums, and upload to S3."""
        import logging
        
        logger = logging.getLogger(__name__)
        s3_client = boto3.client("s3")
        uploaded_files = []
        
        # Connect to FTP
        ftp = ftplib.FTP(ENSEMBL_FTP_HOST)
        ftp.login()
        ftp.cwd(ENSEMBL_FTP_PATH)
        
        # Download checksum file
        checksums_content = []
        ftp.retrlines("RETR CHECKSUMS", checksums_content.append)
        checksums_dict = {}
        
        for line in checksums_content:
            if line.strip():
                parts = line.split()
                if len(parts) >= 2:
                    checksums_dict[parts[1]] = parts[0]
        
        # Get current version from directory listing
        files = []
        ftp.retrlines("LIST", files.append)
        
        # Find the latest version
        version = None
        for file_info in files:
            if "Homo_sapiens.GRCh38" in file_info and ".tsv.gz" in file_info:
                # Extract version from filename
                filename = file_info.split()[-1]
                if "canonical" in filename:
                    version = filename.split(".")[2]
                    break
        
        if not version:
            raise ValueError("Could not determine Ensembl version")
        
        logger.info(f"Using Ensembl version: {version}")
        
        # Download and upload each file type
        for file_type in FILE_TYPES:
            filename = f"Homo_sapiens.GRCh38.{version}.{file_type}.tsv.gz"
            local_path = f"/tmp/{filename}"
            s3_key = f"{S3_PREFIX}/{filename}"
            
            try:
                # Download file
                logger.info(f"Downloading {filename} from FTP")
                with open(local_path, "wb") as f:
                    ftp.retrbinary(f"RETR {filename}", f.write)
                
                # Verify checksum
                with open(local_path, "rb") as f:
                    file_content = f.read()
                    md5_hash = hashlib.md5(file_content).hexdigest()
                
                expected_md5 = checksums_dict.get(filename)
                if expected_md5 and md5_hash != expected_md5:
                    raise ValueError(f"Checksum mismatch for {filename}")
                
                # Upload to S3
                logger.info(f"Uploading {filename} to S3 bucket {S3_BUCKET}")
                s3_client.upload_file(local_path, S3_BUCKET, s3_key)
                uploaded_files.append(s3_key)
                
                # Clean up local file
                os.remove(local_path)
                
            except Exception as e:
                logger.error(f"Failed to process {filename}: {str(e)}")
                if os.path.exists(local_path):
                    os.remove(local_path)
                raise
        
        ftp.quit()
        logger.info(f"Successfully uploaded {len(uploaded_files)} files to S3")
        return uploaded_files
    
    def process_ensembl_mapping(**context):
        """Process Ensembl mapping files with Spark and load into structured table."""
        # This function is a placeholder for the Spark job configuration
        # The actual processing is done by SparkSubmitOperator
        pass
    
    # Task 1: Download and upload files
    download_upload_task = PythonOperator(
        task_id="download_and_upload_ensembl_files",
        python_callable=download_and_upload_ensembl_files,
    )
    
    # Task 2: Process with Spark
    spark_process_task = SparkSubmitOperator(
        task_id="process_ensembl_mapping",
        application="bio.ferlab.datalake.spark3.publictables.ImportPublicTable",
        conn_id="spark_default",
        application_args=[
            "--table_name", "ensembl_mapping",
            "--steps", "default",
            "--input_path", f"s3a://{S3_BUCKET}/{S3_PREFIX}/",
        ],
        conf={
            "spark.app.name": "etl_import_ensembl_table",
            "spark.sql.catalogImplementation": "hive",
        },
        driver_memory="4g",
        executor_memory="8g",
        executor_cores="2",
        num_executors=4,
        name="etl_import_ensembl_table",
    )
    
    # Set up dependencies
    download_upload_task >> spark_process_task