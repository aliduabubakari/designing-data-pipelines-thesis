from dagster import job, op
import os
import requests
import hashlib
import boto3
from urllib.parse import urljoin
from typing import List


@op
def download_and_upload_ensembl_files():
    """
    Download Ensembl mapping files from FTP, verify checksums, and upload to S3.
    """
    base_url = "http://ftp.ensembl.org/pub/current_tsv/homo_sapiens/"
    file_types = ["canonical", "ena", "entrez", "refseq", "uniprot"]
    version = "110"  # In real use, this would be dynamically determined

    # Download CHECKSUMS file
    checksums_url = urljoin(base_url, "CHECKSUMS")
    checksums_response = requests.get(checksums_url)
    checksums_response.raise_for_status()
    checksum_lines = checksums_response.text.strip().split("\n")
    checksum_dict = {}
    for line in checksum_lines:
        parts = line.split()
        if len(parts) == 2:
            checksum_dict[parts[1]] = parts[0]

    s3_client = boto3.client("s3")
    bucket_name = f"cqgc-{os.getenv('ENV', 'dev')}-app-datalake"

    uploaded_files = []
    for file_type in file_types:
        filename = f"Homo_sapiens.GRCh38.{version}.{file_type}.tsv.gz"
        file_url = urljoin(base_url, filename)

        # Download file
        response = requests.get(file_url, stream=True)
        response.raise_for_status()

        # Verify checksum
        md5_hash = hashlib.md5()
        for chunk in response.iter_content(chunk_size=8192):
            md5_hash.update(chunk)
        actual_checksum = md5_hash.hexdigest()
        expected_checksum = checksum_dict.get(filename)
        if expected_checksum and actual_checksum != expected_checksum:
            raise ValueError(f"Checksum mismatch for {filename}")

        # Upload to S3
        s3_key = f"raw/landing/ensembl/{filename}"
        s3_client.put_object(Bucket=bucket_name, Key=s3_key, Body=response.content)
        uploaded_files.append(s3_key)

    return uploaded_files


@op
def process_ensembl_with_spark(uploaded_files: List[str]):
    """
    Simulate Spark processing of Ensembl files into a structured table.
    In production, this would submit a Spark job to Kubernetes.
    """
    # In real implementation, this would use a Spark-on-K8s client or similar
    # For this example, we simulate success
    if not uploaded_files:
        raise ValueError("No files to process")

    # Simulate Spark job execution
    print(f"Processing {len(uploaded_files)} files with Spark...")
    print("Spark class: bio.ferlab.datalake.spark3.publictables.ImportPublicTable")
    print("Output table: ensembl_mapping")
    return "ensembl_mapping"


@job
def etl_import_ensembl():
    files = download_and_upload_ensembl_files()
    process_ensembl_with_spark(files)


if __name__ == "__main__":
    etl_import_ensembl.execute_in_process()