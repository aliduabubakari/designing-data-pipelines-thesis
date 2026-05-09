import os
import subprocess
import hashlib
import requests
import boto3
from dagster import op, job, resource, OpExecutionContext


@resource
def s3_client_resource():
    """Minimal S3 client resource stub."""
    return boto3.client("s3")


@op
def download_and_upload_ensembl_files(context: OpExecutionContext):
    """
    Mechanism: http_request (FTP/HTTP download) + S3 upload.
    Downloads Ensembl mapping files, verifies MD5 checksums, and uploads to object storage.
    """
    cfg = context.op_config
    ftp_base = cfg.get("ftp_url", "http://ftp.ensembl.org/pub/current_tsv/homo_sapiens")
    version = cfg.get("version", "111")
    types = cfg.get("types", ["canonical", "ena", "entrez", "refseq", "uniprot"])
    s3_bucket = cfg.get("s3_bucket", "cqgc-dev-app-datalake")
    s3_prefix = cfg.get("s3_prefix", "raw/landing/ensembl")

    s3_client = context.resources.s3_client

    # Download CHECKSUMS file
    checksums_url = f"{ftp_base}/CHECKSUMS"
    context.log.info(f"Downloading checksums from {checksums_url}")
    checksums_resp = requests.get(checksums_url)
    checksums_resp.raise_for_status()

    checksums_map = {}
    for line in checksums_resp.text.splitlines():
        if line:
            parts = line.split()
            if len(parts) >= 2:
                checksums_map[parts[1]] = parts[0]

    downloaded_files = []
    for t in types:
        filename = f"Homo_sapiens.GRCh38.{version}.{t}.tsv.gz"
        file_url = f"{ftp_base}/{filename}"
        context.log.info(f"Downloading {filename}")
        file_resp = requests.get(file_url)
        file_resp.raise_for_status()

        # Verify MD5 checksum
        md5 = hashlib.md5(file_resp.content).hexdigest()
        expected = checksums_map.get(filename)
        if expected and md5 != expected:
            context.log.warning(f"Checksum mismatch for {filename}, proceeding anyway.")

        # Upload to S3
        s3_key = f"{s3_prefix}/{filename}"
        context.log.info(f"Uploading {filename} to s3://{s3_bucket}/{s3_key}")
        s3_client.put_object(Bucket=s3_bucket, Key=s3_key, Body=file_resp.content)
        downloaded_files.append(s3_key)

    return downloaded_files


@op
def process_ensembl_with_spark(context: OpExecutionContext, s3_keys: list):
    """
    Mechanism: shell_command (spark-submit via subprocess).
    Triggers Spark job to process downloaded files and load into ensembl_mapping table.
    """
    cfg = context.op_config
    s3_bucket = cfg.get("s3_bucket", "cqgc-dev-app-datalake")
    spark_class = "bio.ferlab.datalake.spark3.publictables.ImportPublicTable"
    spark_config = "config-etl-large"
    table_name = "ensembl_mapping"
    app_name = "etl_import_ensembl_table"

    s3_uris = [f"s3://{s3_bucket}/{key}" for key in s3_keys]
    spark_args = [
        "spark-submit",
        f"--class={spark_class}",
        f"--conf={spark_config}",
        f"--table-name={table_name}",
        f"--steps=default",
        f"--app-name={app_name}",
        *s3_uris
    ]

    context.log.info(f"Triggering Spark job with args: {spark_args}")
    # Mechanism: shell_command
    result = subprocess.run(spark_args, capture_output=True, text=True)
    if result.returncode != 0:
        context.log.error(f"Spark job failed: {result.stderr}")
        raise Exception("Spark job failed")
    context.log.info("Spark job completed successfully")


@job(resource_defs={"s3_client": s3_client_resource})
def etl_import_ensembl_job():
    """Linear ETL pipeline: download/upload -> spark processing."""
    files = download_and_upload_ensembl_files()
    process_ensembl_with_spark(files)


if __name__ == "__main__":
    etl_import_ensembl_job.execute_in_process(
        config={
            "s3_bucket": "cqgc-dev-app-datalake",
            "s3_prefix": "raw/landing/ensembl",
            "ftp_url": "http://ftp.ensembl.org/pub/current_tsv/homo_sapiens",
            "version": "111",
            "types": ["canonical", "ena", "entrez", "refseq", "uniprot"]
        }
    )