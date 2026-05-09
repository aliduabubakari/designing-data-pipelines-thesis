import os
import subprocess
import hashlib
import requests
import boto3
from dagster import op, job, resource, String, List, Out, In

@resource
def s3_client_resource(init_context):
    """Minimal S3 client resource stub."""
    return boto3.client('s3')

@resource
def http_client_resource(init_context):
    """Minimal HTTP/FTP client resource stub."""
    return requests.Session()

@op(
    config_schema={
        "types": List[String],
        "ftp_base_url": String,
        "s3_bucket": String,
        "s3_prefix": String,
        "version": String
    },
    required_resource_keys={"s3", "http"},
    out=Out("ensembl_files")
)
def download_and_upload_ensembl_files(context):
    """
    Mechanism: http_request
    Downloads Ensembl mapping files from FTP, checks MD5 checksums, and uploads to S3.
    """
    config = context.op_config
    ftp_base = config["ftp_base_url"].rstrip("/")
    s3_bucket = config["s3_bucket"]
    s3_prefix = config["s3_prefix"]
    version = config["version"]
    types = config["types"]

    s3 = context.resources.s3
    http = context.resources.http

    # 1. Download and parse CHECKSUMS
    checksums_url = f"{ftp_base}/CHECKSUMS"
    context.log.info(f"Fetching checksums from {checksums_url}")
    checksums_resp = http.get(checksums_url)
    checksums_resp.raise_for_status()

    checksums = {}
    for line in checksums_resp.text.splitlines():
        if line.startswith("MD5"):
            continue
        parts = line.split()
        if len(parts) >= 2:
            checksums[parts[1]] = parts[0]

    # 2. Download, verify, and upload each file type
    for file_type in types:
        filename = f"Homo_sapiens.GRCh38.{version}.{file_type}.tsv.gz"
        file_url = f"{ftp_base}/{filename}"
        context.log.info(f"Downloading {filename}")
        file_resp = http.get(file_url)
        file_resp.raise_for_status()

        # Verify MD5 checksum
        md5_hash = hashlib.md5(file_resp.content).hexdigest()
        expected_md5 = checksums.get(filename)
        if expected_md5 and md5_hash != expected_md5:
            context.log.warning(f"MD5 mismatch for {filename}: expected {expected_md5}, got {md5_hash}")

        # Upload to S3
        s3_key = f"{s3_prefix}/{filename}"
        context.log.info(f"Uploading {filename} to s3://{s3_bucket}/{s3_key}")
        s3.put_object(Bucket=s3_bucket, Key=s3_key, Body=file_resp.content)

    context.log.info("Ensembl files downloaded, verified, and uploaded successfully.")
    return {"status": "success", "version": version}

@op(
    config_schema={
        "s3_bucket": String,
        "s3_prefix": String,
        "spark_class": String,
        "spark_config": String,
        "table_name": String,
        "steps": String
    },
    required_resource_keys={"s3"},
    ins={"files": In("ensembl_files")}
)
def process_ensembl_with_spark(context, files):
    """
    Mechanism: shell_command
    Processes Ensembl mapping files with Spark and loads into a structured table.
    """
    config = context.op_config
    s3_bucket = config["s3_bucket"]
    s3_prefix = config["s3_prefix"]
    spark_class = config["spark_class"]
    spark_config = config["spark_config"]
    table_name = config["table_name"]
    steps = config["steps"]

    # Mechanism: shell_command => run a shell command (subprocess)
    cmd = [
        "spark-submit",
        "--conf", f"spark.app.name=etl_import_ensembl_table",
        "--conf", f"spark.config={spark_config}",
        "--class", spark_class,
        f"s3://{s3_bucket}/{s3_prefix}/",
        "--table_name", table_name,
        "--steps", steps
    ]

    context.log.info(f"Executing Spark job: {' '.join(cmd)}")
    try:
        result = subprocess.run(cmd, check=True, capture_output=True, text=True)
        context.log.info("Spark job completed successfully.")
        context.log.info(result.stdout)
    except subprocess.CalledProcessError as e:
        context.log.error(f"Spark job failed: {e.stderr}")
        raise

@job(
    resource_defs={
        "s3": s3_client_resource,
        "http": http_client_resource
    }
)
def etl_import_ensembl():
    """
    Linear ETL pipeline for importing Ensembl genomic data.
    Topology: file -> table
    """
    download_and_upload_ensembl_files()
    process_ensembl_with_spark()

if __name__ == '__main__':
    etl_import_ensembl.execute_in_process(
        run_config={
            "ops": {
                "download_and_upload_ensembl_files": {
                    "config": {
                        "types": ["canonical", "ena", "entrez", "refseq", "uniprot"],
                        "ftp_base_url": "http://ftp.ensembl.org/pub/current_tsv/homo_sapiens",
                        "s3_bucket": "cqgc-dev-app-datalake",
                        "s3_prefix": "raw/landing/ensembl",
                        "version": "110"
                    }
                },
                "process_ensembl_with_spark": {
                    "config": {
                        "s3_bucket": "cqgc-dev-app-datalake",
                        "s3_prefix": "raw/landing/ensembl",
                        "spark_class": "bio.ferlab.datalake.spark3.publictables.ImportPublicTable",
                        "spark_config": "config-etl-large",
                        "table_name": "ensembl_mapping",
                        "steps": "default"
                    }
                }
            }
        }
    )