from __future__ import annotations

import os
import ftplib
import hashlib
from datetime import datetime
from typing import List, Dict, Any

from airflow.models.dag import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.apache.spark.operators.spark_submit import SparkSubmitOperator
from airflow.providers.amazon.aws.hooks.s3 import S3Hook
from airflow.utils.task_group import TaskGroup

# Default arguments
default_args = {
    "owner": "airflow",
    "depends_on_past": False,
    "start_date": datetime(2022, 1, 1),
    "email_on_failure": False,
    "email_on_retry": False,
    "retries": 0,
}

# Constants
ENSEMBL_FTP_HOST = "ftp.ensembl.org"
ENSEMBL_FTP_PATH = "/pub/current_tsv/homo_sapiens"
S3_BUCKET_PREFIX = "cqgc-{env}-app-datalake"
S3_LANDING_PATH = "raw/landing/ensembl"
FILE_TYPES = ["canonical", "ena", "entrez", "refseq", "uniprot"]


def get_ensembl_version() -> str:
    """Get the current Ensembl version from FTP."""
    try:
        ftp = ftplib.FTP(ENSEMBL_FTP_HOST)
        ftp.login()
        # List directory to find version folder
        files = []
        ftp.retrlines(f"LIST {ENSEMBL_FTP_PATH}", files.append)
        ftp.quit()
        
        # Extract version from directory listing
        for line in files:
            if "GRCh38" in line:
                # Extract version from filename pattern
                parts = line.split()
                for part in parts:
                    if "GRCh38" in part and "." in part:
                        version = part.split(".")[2]
                        return version
        return "current"
    except Exception as e:
        print(f"Error getting version: {e}")
        return "current"


def download_file_from_ftp(ftp_host: str, remote_path: str, local_path: str) -> bool:
    """Download a file from FTP."""
    try:
        ftp = ftplib.FTP(ftp_host)
        ftp.login()
        with open(local_path, "wb") as f:
            ftp.retrbinary(f"RETR {remote_path}", f.write)
        ftp.quit()
        return True
    except Exception as e:
        print(f"Error downloading {remote_path}: {e}")
        return False


def verify_checksum(file_path: str, expected_md5: str) -> bool:
    """Verify MD5 checksum of a file."""
    hash_md5 = hashlib.md5()
    with open(file_path, "rb") as f:
        for chunk in iter(lambda: f.read(4096), b""):
            hash_md5.update(chunk)
    return hash_md5.hexdigest() == expected_md5


def parse_checksums(checksums_content: str) -> Dict[str, str]:
    """Parse checksums file content."""
    checksums = {}
    for line in checksums_content.split("\n"):
        if line.strip():
            parts = line.split()
            if len(parts) >= 2:
                checksums[parts[1]] = parts[0]
    return checksums


def download_and_upload_ensembl_files(**context: Any) -> None:
    """Download Ensembl mapping files from FTP and upload to S3."""
    env = context.get("var", {}).get("value", {}).get("env", "dev")
    s3_bucket = S3_BUCKET_PREFIX.format(env=env)
    s3_hook = S3Hook(aws_conn_id="aws_default")
    
    # Get current version
    version = get_ensembl_version()
    print(f"Using Ensembl version: {version}")
    
    # Download checksums file
    checksums_path = f"{ENSEMBL_FTP_PATH}/CHECKSUMS"
    local_checksums = "/tmp/ensembl_checksums.txt"
    
    if not download_file_from_ftp(ENSEMBL_FTP_HOST, checksums_path, local_checksums):
        raise Exception("Failed to download checksums file")
    
    # Parse checksums
    with open(local_checksums, "r") as f:
        checksums_content = f.read()
    checksums = parse_checksums(checksums_content)
    
    # Download and upload each file type
    for file_type in FILE_TYPES:
        filename = f"Homo_sapiens.GRCh38.{version}.{file_type}.tsv.gz"
        remote_path = f"{ENSEMBL_FTP_PATH}/{filename}"
        local_path = f"/tmp/{filename}"
        s3_key = f"{S3_LANDING_PATH}/{filename}"
        
        print(f"Processing {filename}")
        
        # Download file
        if not download_file_from_ftp(ENSEMBL_FTP_HOST, remote_path, local_path):
            print(f"Failed to download {filename}")
            continue
        
        # Verify checksum
        expected_md5 = checksums.get(filename)
        if expected_md5 and not verify_checksum(local_path, expected_md5):
            print(f"Checksum verification failed for {filename}")
            os.remove(local_path)
            continue
        
        # Upload to S3
        try:
            s3_hook.load_file(
                filename=local_path,
                key=s3_key,
                bucket_name=s3_bucket,
                replace=True
            )
            print(f"Uploaded {filename} to s3://{s3_bucket}/{s3_key}")
        except Exception as e:
            print(f"Failed to upload {filename}: {e}")
        finally:
            # Clean up local file
            if os.path.exists(local_path):
                os.remove(local_path)
    
    # Clean up checksums file
    if os.path.exists(local_checksums):
        os.remove(local_checksums)


with DAG(
    dag_id="etl_import_ensembl",
    default_args=default_args,
    schedule_interval=None,
    catchup=False,
    tags=["genomics", "etl", "ensembl"],
    description="ETL pipeline for importing Ensembl genomic data from FTP to object storage and processing with Spark",
) as dag:
    
    # Step 1: Download and upload files
    download_upload_task = PythonOperator(
        task_id="download_and_upload_ensembl_files",
        python_callable=download_and_upload_ensembl_files,
    )
    
    # Step 2: Process with Spark
    spark_process_task = SparkSubmitOperator(
        task_id="process_ensembl_mapping",
        application="bio.ferlab.datalake.spark3.publictables.ImportPublicTable",
        conn_id="spark_default",
        driver_memory="4g",
        executor_memory="8g",
        executor_cores="2",
        num_executors="4",
        conf={
            "spark.yarn.queue": "etl",
            "spark.sql.shuffle.partitions": "200",
        },
        application_args=[
            "--table_name", "ensembl_mapping",
            "--steps", "default",
            "--input_path", f"s3://{{{{ var.value.env }}}}-app-datalake/{S3_LANDING_PATH}/",
        ],
        name="etl_import_ensembl_table",
        verbose=True,
    )
    
    # Set dependencies
    download_upload_task >> spark_process_task