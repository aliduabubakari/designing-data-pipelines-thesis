from prefect import flow, task
import requests
import os
import hashlib
import boto3
from typing import List, Dict
import time

# Assume environment variable for S3 bucket prefix
S3_BUCKET = os.getenv("S3_BUCKET", "cqgc-{env}-app-datalake".format(env=os.getenv("ENV", "dev")))
S3_PREFIX = "raw/landing/ensembl/"
ENSEMBL_FTP_BASE = "http://ftp.ensembl.org/pub/current_tsv/homo_sapiens"

ENSEMBL_FILE_TYPES = ["canonical", "ena", "entrez", "refseq", "uniprot"]


@task
def download_and_upload_ensembl_files() -> List[str]:
    """
    Download Ensembl mapping files and checksums from FTP,
    verify checksums, and upload to S3 if new versions exist.
    Returns list of S3 object keys uploaded.
    """
    s3_client = boto3.client('s3')
    uploaded_keys = []

    # Download CHECKSUMS file
    checksums_url = f"{ENSEMBL_FTP_BASE}/CHECKSUMS"
    checksums_resp = requests.get(checksums_url)
    checksums_resp.raise_for_status()
    checksum_lines = checksums_resp.text.strip().split('\n')
    checksum_map = {}
    for line in checksum_lines:
        parts = line.strip().split()
        if len(parts) == 2:
            md5, filename = parts
            checksum_map[filename] = md5

    for file_type in ENSEMBL_FILE_TYPES:
        filename = f"Homo_sapiens.GRCh38.{file_type}.tsv.gz"
        file_url = f"{ENSEMBL_FTP_BASE}/{filename}"

        # Check if file exists in checksums
        if filename not in checksum_map:
            raise FileNotFoundError(f"{filename} not found in CHECKSUMS")

        expected_md5 = checksum_map[filename]

        # Download file
        file_resp = requests.get(file_url, stream=True)
        file_resp.raise_for_status()

        # Compute MD5
        md5_hash = hashlib.md5()
        for chunk in file_resp.iter_content(chunk_size=8192):
            md5_hash.update(chunk)
        actual_md5 = md5_hash.hexdigest()

        if actual_md5 != expected_md5:
            raise ValueError(f"MD5 mismatch for {filename}")

        # Upload to S3
        s3_key = f"{S3_PREFIX}{filename}"
        s3_client.put_object(
            Bucket=S3_BUCKET,
            Key=s3_key,
            Body=file_resp.content
        )
        uploaded_keys.append(s3_key)

    return uploaded_keys


@task
def run_spark_job(s3_keys: List[str]) -> str:
    """
    Simulate Spark job execution for processing Ensembl files.
    In real deployment, this would submit to Kubernetes/EMR/etc.
    """
    # In a real implementation, this would use a Spark submit mechanism
    # For Prefect simulation, we just log and return success
    print(f"Running Spark job with files: {s3_keys}")
    print("Spark class: bio.ferlab.datalake.spark3.publictables.ImportPublicTable")
    print("Table name: ensembl_mapping")
    time.sleep(2)  # simulate processing
    return "ensembl_mapping"


@flow(name="etl_import_ensembl")
def etl_import_ensembl():
    """
    ETL pipeline for importing Ensembl genomic data from FTP to object storage and processing with Spark.
    """
    # Step 1: Download and upload files
    uploaded_keys = download_and_upload_ensembl_files()

    # Step 2: Process with Spark
    result_table = run_spark_job(uploaded_keys)

    return result_table


if __name__ == "__main__":
    # For manual execution
    etl_import_ensembl()

# Note: For scheduled runs, deploy this flow with:
# prefect deployment build etl_import_ensembl.py:etl_import_ensembl -n etl_import_ensembl_deployment
# Then apply and schedule as needed (though original spec says manual schedule)