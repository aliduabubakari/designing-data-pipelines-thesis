import os
import hashlib
import requests
from urllib.parse import urljoin
from dagster import job, op, get_dagster_logger


@op
def download_and_upload_ensembl_files():
    """
    Download Ensembl mapping files from FTP, verify checksums, and upload to S3-compatible storage.
    """
    logger = get_dagster_logger()
    base_url = "http://ftp.ensembl.org/pub/current_tsv/homo_sapiens/"
    types = ["canonical", "ena", "entrez", "refseq", "uniprot"]
    bucket_prefix = "raw/landing/ensembl/"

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

    # Simulate S3 client (in real use, use boto3 or similar)
    uploaded_files = []

    for file_type in types:
        filename = f"Homo_sapiens.GRCh38.{{version}}.{file_type}.tsv.gz"
        # In real pipeline, {version} would be extracted from FTP listing or checksums
        # For this example, assume version is embedded in filename on server
        # We'll use a placeholder version "110" for demonstration
        version = "110"
        actual_filename = f"Homo_sapiens.GRCh38.{version}.{file_type}.tsv.gz"
        file_url = urljoin(base_url, actual_filename)

        # Download file
        logger.info(f"Downloading {actual_filename} from {file_url}")
        file_response = requests.get(file_url, stream=True)
        file_response.raise_for_status()

        # Verify checksum
        expected_checksum = checksum_dict.get(actual_filename)
        if expected_checksum:
            md5_hash = hashlib.md5()
            for chunk in file_response.iter_content(chunk_size=8192):
                md5_hash.update(chunk)
            actual_checksum = md5_hash.hexdigest()
            if actual_checksum != expected_checksum:
                raise ValueError(f"Checksum mismatch for {actual_filename}")
            logger.info(f"Checksum verified for {actual_filename}")
        else:
            logger.warning(f"No checksum found for {actual_filename}")

        # Simulate upload to S3
        s3_key = f"{bucket_prefix}{actual_filename}"
        logger.info(f"Uploading to {s3_key}")
        # In real code: s3_client.upload_fileobj(...)
        uploaded_files.append(s3_key)

    return uploaded_files


@op
def process_ensembl_with_spark(uploaded_files):
    """
    Process Ensembl mapping files with Spark and load into structured table.
    """
    logger = get_dagster_logger()
    logger.info(f"Processing files with Spark: {uploaded_files}")

    # In a real implementation, this would submit a Spark job via Kubernetes,
    # Livy, or another Spark orchestrator.
    # For this example, we simulate the Spark job execution.

    spark_class = "bio.ferlab.datalake.spark3.publictables.ImportPublicTable"
    table_name = "ensembl_mapping"
    app_name = "etl_import_ensembl_table"

    logger.info(f"Submitting Spark job: {app_name}")
    logger.info(f"Main class: {spark_class}")
    logger.info(f"Target table: {table_name}")

    # Simulate successful processing
    return f"Table {table_name} successfully loaded"


@job
def etl_import_ensembl():
    files = download_and_upload_ensembl_files()
    process_ensembl_with_spark(files)


if __name__ == "__main__":
    etl_import_ensembl.execute_in_process()