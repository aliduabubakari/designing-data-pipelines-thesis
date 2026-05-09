from __future__ import annotations

import os
from datetime import datetime
from typing import Any, Dict, List

import requests
from airflow.models.dag import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.amazon.aws.operators.s3 import S3CreateObjectOperator
from airflow.providers.apache.spark.operators.spark_submit import SparkSubmitOperator
from airflow.sensors.filesystem import FileSensor
from botocore.exceptions import ClientError

# Default arguments
default_args = {
    "owner": "airflow",
    "depends_on_past": False,
    "start_date": datetime(2022, 1, 1),
    "retries": 1,
    "retry_delay": 300,
    "email_on_failure": False,
    "email_on_retry": False,
}

# Constants
ENSEMBL_FTP_BASE_URL = "http://ftp.ensembl.org/pub/current_tsv/homo_sapiens"
S3_BUCKET = "cqgc-prod-app-datalake"  # Default to prod, can be overridden
S3_PREFIX = "raw/landing/ensembl"
FILE_TYPES = ["canonical", "ena", "entrez", "refseq", "uniprot"]
CHECKSUMS_FILE = "CHECKSUMS"


def download_and_upload_ensembl_files(**context: Any) -> None:
    """
    Download Ensembl mapping files from FTP and upload to S3.
    This function handles downloading, checksum verification, and S3 upload.
    """
    import hashlib
    import tempfile
    from urllib.parse import urljoin

    # Download checksums file first
    checksums_url = urljoin(ENSEMBL_FTP_BASE_URL + "/", CHECKSUMS_FILE)
    try:
        response = requests.get(checksums_url)
        response.raise_for_status()
        checksums_content = response.text
    except requests.RequestException as e:
        raise Exception(f"Failed to download checksums file: {e}")

    # Parse checksums
    checksums: Dict[str, str] = {}
    for line in checksums_content.splitlines():
        if line.strip():
            parts = line.split()
            if len(parts) >= 2:
                checksums[parts[1]] = parts[0]

    # Download and upload each file type
    for file_type in FILE_TYPES:
        # Determine the latest version from checksums
        pattern = f"Homo_sapiens.GRCh38.{file_type}.tsv.gz"
        matching_files = [f for f in checksums.keys() if pattern in f]
        
        if not matching_files:
            raise Exception(f"No matching file found for type: {file_type}")
        
        # Use the first matching file (should be only one)
        filename = matching_files[0]
        file_url = urljoin(ENSEMBL_FTP_BASE_URL + "/", filename)
        
        # Download file
        try:
            response = requests.get(file_url, stream=True)
            response.raise_for_status()
            
            # Calculate MD5 checksum while downloading
            md5_hash = hashlib.md5()
            with tempfile.NamedTemporaryFile(delete=False, suffix=".gz") as tmp_file:
                for chunk in response.iter_content(chunk_size=8192):
                    if chunk:
                        tmp_file.write(chunk)
                        md5_hash.update(chunk)
                tmp_file_path = tmp_file.name
            
            # Verify checksum
            calculated_checksum = md5_hash.hexdigest()
            expected_checksum = checksums.get(filename, "")
            
            if calculated_checksum != expected_checksum:
                os.unlink(tmp_file_path)
                raise Exception(f"Checksum mismatch for {filename}: expected {expected_checksum}, got {calculated_checksum}")
            
            # Upload to S3
            s3_key = f"{S3_PREFIX}/{filename}"
            
            # Use S3CreateObjectOperator through task instance
            task_instance = context["task_instance"]
            s3_upload_task = S3CreateObjectOperator(
                task_id=f"upload_{file_type}_to_s3",
                aws_conn_id="aws_default",
                bucket_name=S3_BUCKET,
                key=s3_key,
                filename=tmp_file_path,
                replace=True,
            )
            s3_upload_task.execute(context)
            
            # Clean up temporary file
            os.unlink(tmp_file_path)
            
            print(f"Successfully uploaded {filename} to s3://{S3_BUCKET}/{s3_key}")
            
        except requests.RequestException as e:
            raise Exception(f"Failed to download {filename}: {e}")
        except ClientError as e:
            if os.path.exists(tmp_file_path):
                os.unlink(tmp_file_path)
            raise Exception(f"Failed to upload {filename} to S3: {e}")
        except Exception as e:
            if os.path.exists(tmp_file_path):
                os.unlink(tmp_file_path)
            raise e


with DAG(
    dag_id="etl_import_ensembl",
    default_args=default_args,
    schedule_interval=None,  # Manual scheduling
    catchup=False,
    tags=["genomics", "etl", "ensembl"],
    description="ETL pipeline for importing Ensembl genomic data from FTP to object storage and processing with Spark",
) as dag:
    
    # Task 1: Download Ensembl mapping files from FTP and upload to S3
    download_and_upload_task = PythonOperator(
        task_id="download_and_upload_ensembl_files",
        python_callable=download_and_upload_ensembl_files,
    )
    
    # Task 2: Process Ensembl mapping files with Spark
    spark_processing_task = SparkSubmitOperator(
        task_id="process_ensembl_mapping",
        application="bio.ferlab.datalake.spark3.publictables.ImportPublicTable",
        conn_id="spark_default",
        conf={
            "spark.app.name": "etl_import_ensembl_table",
            "spark.config": "config-etl-large",
        },
        application_args=[
            "--table_name", "ensembl_mapping",
            "--steps", "default",
            "--input_path", f"s3a://{S3_BUCKET}/{S3_PREFIX}/",
        ],
        driver_memory="4g",
        executor_memory="8g",
        executor_cores="2",
        num_executors="4",
        name="etl_import_ensembl_table",
    )
    
    # Set dependencies
    download_and_upload_task >> spark_processing_task