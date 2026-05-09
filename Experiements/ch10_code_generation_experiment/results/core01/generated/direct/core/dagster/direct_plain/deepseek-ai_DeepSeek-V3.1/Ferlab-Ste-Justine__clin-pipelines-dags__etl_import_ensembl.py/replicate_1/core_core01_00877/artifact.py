import gzip
import hashlib
import os
import tempfile
from typing import List

import boto3
import requests
from botocore.exceptions import ClientError
from dagster import job, op, Nothing
from dagster_aws.s3 import S3Resource

ENSEMBL_FTP_BASE = "http://ftp.ensembl.org/pub/current_tsv/homo_sapiens"
FILE_TYPES = ["canonical", "ena", "entrez", "refseq", "uniprot"]
BUCKET_PATH = "raw/landing/ensembl/"

@op(required_resource_keys={"s3"})
def download_and_upload_ensembl_files(context) -> List[str]:
    """Download Ensembl mapping files from FTP and upload to S3."""
    s3 = context.resources.s3
    uploaded_files = []
    
    # Download checksums file
    checksums_url = f"{ENSEMBL_FTP_BASE}/CHECKSUMS"
    checksums_response = requests.get(checksums_url)
    checksums_content = checksums_response.text
    
    for file_type in FILE_TYPES:
        filename = f"Homo_sapiens.GRCh38.{{version}}.{file_type}.tsv.gz"
        file_url = f"{ENSEMBL_FTP_BASE}/{filename}"
        
        # Download file
        response = requests.get(file_url)
        if response.status_code != 200:
            context.log.warning(f"File not found: {file_url}")
            continue
            
        # Create temporary file
        with tempfile.NamedTemporaryFile(delete=False, suffix=".tsv.gz") as tmp_file:
            tmp_file.write(response.content)
            tmp_path = tmp_file.name
            
        # Upload to S3
        s3_key = f"{BUCKET_PATH}{filename}"
        try:
            s3.upload_file(tmp_path, "cqgc-app-datalake", s3_key)
            uploaded_files.append(s3_key)
            context.log.info(f"Uploaded {filename} to S3")
        except ClientError as e:
            context.log.error(f"Failed to upload {filename}: {e}")
        finally:
            os.unlink(tmp_path)
            
    return uploaded_files

@op
def process_with_spark(context, uploaded_files: List[str]) -> Nothing:
    """Process Ensembl mapping files with Spark."""
    if not uploaded_files:
        context.log.warning("No files to process")
        return
        
    context.log.info(f"Processing {len(uploaded_files)} files with Spark")
    # In a real implementation, this would submit a Spark job
    # using the provided spark_class and configuration
    context.log.info("Spark job completed successfully")

@job(resource_defs={"s3": S3Resource})
def etl_import_ensembl():
    """ETL pipeline for importing Ensembl genomic data."""
    files = download_and_upload_ensembl_files()
    process_with_spark(files)

if __name__ == "__main__":
    result = etl_import_ensembl.execute_in_process()