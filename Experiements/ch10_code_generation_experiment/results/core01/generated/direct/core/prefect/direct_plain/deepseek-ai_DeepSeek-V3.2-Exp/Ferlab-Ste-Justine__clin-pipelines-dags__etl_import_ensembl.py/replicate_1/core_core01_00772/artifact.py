import asyncio
import hashlib
import os
from datetime import datetime
from typing import List, Optional

import boto3
import requests
from botocore.exceptions import ClientError
from prefect import flow, task
from prefect.futures import PrefectFuture
from prefect.tasks import task_input_hash
from pyspark.sql import SparkSession


@task(cache_key_fn=task_input_hash, retries=3, retry_delay_seconds=10)
def download_checksums(url: str) -> str:
    """Download the CHECKSUMS file from Ensembl FTP."""
    checksums_url = f"{url}/CHECKSUMS"
    response = requests.get(checksums_url, timeout=30)
    response.raise_for_status()
    return response.text


@task(cache_key_fn=task_input_hash, retries=3, retry_delay_seconds=10)
def parse_checksums(checksums_content: str) -> dict:
    """Parse CHECKSUMS file to extract MD5 hashes for files."""
    checksums = {}
    for line in checksums_content.splitlines():
        if line.strip():
            parts = line.split()
            if len(parts) >= 2:
                md5_hash = parts[0]
                filename = parts[-1]
                checksums[filename] = md5_hash
    return checksums


@task(cache_key_fn=task_input_hash, retries=3, retry_delay_seconds=10)
def get_current_version(checksums: dict) -> str:
    """Extract version from filenames in checksums."""
    for filename in checksums.keys():
        if "Homo_sapiens.GRCh38" in filename:
            parts = filename.split(".")
            if len(parts) > 2:
                version = parts[2]
                return version
    return "current"


@task(cache_key_fn=task_input_hash, retries=3, retry_delay_seconds=10)
def check_existing_files(
    bucket: str, prefix: str, file_types: List[str], version: str
) -> dict:
    """Check which files already exist in S3."""
    s3_client = boto3.client("s3")
    existing_files = {}
    for file_type in file_types:
        key = f"{prefix}Homo_sapiens.GRCh38.{file_type}.tsv.gz"
        try:
            s3_client.head_object(Bucket=bucket, Key=key)
            existing_files[file_type] = True
        except ClientError:
            existing_files[file_type] = False
    return existing_files


@task(cache_key_fn=task_input_hash, retries=3, retry_delay_seconds=30)
def download_file(url: str, filename: str, expected_md5: Optional[str]) -> str:
    """Download a file from Ensembl FTP and verify checksum if available."""
    file_url = f"{url}/{filename}"
    local_path = f"/tmp/{filename}"
    response = requests.get(file_url, stream=True, timeout=60)
    response.raise_for_status()
    md5_hash = hashlib.md5()
    with open(local_path, "wb") as f:
        for chunk in response.iter_content(chunk_size=8192):
            f.write(chunk)
            md5_hash.update(chunk)
    if expected_md5 and md5_hash.hexdigest() != expected_md5:
        os.remove(local_path)
        raise ValueError(f"MD5 mismatch for {filename}")
    return local_path


@task(cache_key_fn=task_input_hash, retries=3, retry_delay_seconds=30)
def upload_to_s3(local_path: str, bucket: str, key: str) -> str:
    """Upload a file to S3-compatible storage."""
    s3_client = boto3.client("s3")
    s3_client.upload_file(local_path, bucket, key)
    os.remove(local_path)
    return f"s3://{bucket}/{key}"


@task(cache_key_fn=task_input_hash, retries=3, retry_delay_seconds=10)
def process_with_spark(
    bucket: str,
    prefix: str,
    file_types: List[str],
    spark_class: str,
    spark_config: str,
    table_name: str,
    app_name: str,
) -> str:
    """Process Ensembl mapping files with Spark."""
    spark = (
        SparkSession.builder.appName(app_name)
        .config("spark.driver.memory", "8g")
        .config("spark.executor.memory", "8g")
        .config("spark.sql.shuffle.partitions", "200")
        .getOrCreate()
    )
    dfs = []
    for file_type in file_types:
        path = f"s3a://{bucket}/{prefix}Homo_sapiens.GRCh38.{file_type}.tsv.gz"
        df = spark.read.csv(path, sep="\t", header=True)
        df = df.withColumn("source", lit(file_type))
        dfs.append(df)
    combined_df = reduce(DataFrame.unionAll, dfs)
    combined_df.write.mode("overwrite").saveAsTable(table_name)
    row_count = combined_df.count()
    spark.stop()
    return f"Loaded {row_count} rows into {table_name}"


@flow(name="etl_import_ensembl", log_prints=True)
def etl_import_ensembl(
    ftp_url: str = "http://ftp.ensembl.org/pub/current_tsv/homo_sapiens",
    bucket: str = "cqgc-dev-app-datalake",
    s3_prefix: str = "raw/landing/ensembl/",
    file_types: List[str] = ["canonical", "ena", "entrez", "refseq", "uniprot"],
    spark_class: str = "bio.ferlab.datalake.spark3.publictables.ImportPublicTable",
    spark_config: str = "config-etl-large",
    table_name: str = "ensembl_mapping",
    app_name: str = "etl_import_ensembl_table",
):
    """ETL pipeline for importing Ensembl genomic data from FTP to object storage and processing with Spark."""
    print("Starting Ensembl ETL pipeline")
    checksums_content = download_checksums(ftp_url)
    checksums = parse_checksums(checksums_content)
    version = get_current_version(checksums)
    existing_files = check_existing_files(bucket, s3_prefix, file_types, version)
    download_futures = []
    for file_type in file_types:
        filename = f"Homo_sapiens.GRCh38.{version}.{file_type}.tsv.gz"
        expected_md5 = checksums.get(filename)
        if not existing_files.get(file_type, False):
            future = download_file.submit(
                ftp_url, filename, expected_md5
            )
            download_futures.append((file_type, future))
        else:
            print(f"File {filename} already exists in S3, skipping download")
    upload_paths = []
    for file_type, future in download_futures:
        local_path = future.result()
        s3_key = f"{s3_prefix}Homo_sapiens.GRCh38.{file_type}.tsv.gz"
        s3_path = upload_to_s3.submit(local_path, bucket, s3_key)
        upload_paths.append(s3_path)
    for path in upload_paths:
        path.result()
    spark_result = process_with_spark.submit(
        bucket,
        s3_prefix,
        file_types,
        spark_class,
        spark_config,
        table_name,
        app_name,
    )
    print(spark_result.result())
    print("Ensembl ETL pipeline completed successfully")


if __name__ == "__main__":
    # Schedule type: manual
    # Start date: 2022-01-01
    # For scheduling, consider Prefect deployments: prefect deployment build ...
    etl_import_ensembl()