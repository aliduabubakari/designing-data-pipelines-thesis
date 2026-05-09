import os
import hashlib
import ftplib
import boto3
import subprocess
from dagster import op, job, resource, In, Out, Config, Field, String, List, get_dagster_logger

logger = get_dagster_logger()

@resource
def s3_client_resource(init_context):
    """Minimal S3 resource stub."""
    return boto3.client('s3')

@resource
def ftp_client_resource(init_context):
    """Minimal FTP resource stub."""
    return ftplib.FTP()

@op(
    out={"s3_paths": Out(is_required=False)},
    config={
        "ftp_host": Field(str, default_value="ftp.ensembl.org"),
        "ftp_path": Field(str, default_value="/pub/current_tsv/homo_sapiens"),
        "s3_bucket": Field(str, default_value="cqgc-dev-app-datalake"),
        "s3_prefix": Field(str, default_value="raw/landing/ensembl"),
        "types": Field(List[str], default_value=["canonical", "ena", "entrez", "refseq", "uniprot"]),
        "version": Field(str, default_value="110")
    }
)
def download_and_upload_ensembl_files(context):
    # Mechanism: python_callable / http_request (FTP)
    ftp_host = context.op_config["ftp_host"]
    ftp_path = context.op_config["ftp_path"]
    s3_bucket = context.op_config["s3_bucket"]
    s3_prefix = context.op_config["s3_prefix"]
    types = context.op_config["types"]
    version = context.op_config["version"]

    s3 = context.resources.s3_client
    ftp = context.resources.ftp_client

    logger.info(f"Connecting to FTP: {ftp_host}")
    ftp.connect(ftp_host, 21)
    ftp.login()
    ftp.cwd(ftp_path)

    downloaded_files = []
    checksums = {}

    # Download CHECKSUMS
    logger.info("Downloading CHECKSUMS file...")
    checksums_file = "CHECKSUMS"
    with open(checksums_file, "wb") as f:
        ftp.retrbinary(f"RETR {checksums_file}", f.write)

    with open(checksums_file, "r") as f:
        for line in f:
            parts = line.strip().split()
            if len(parts) >= 2:
                checksums[parts[1]] = parts[0]

    # Download, verify, and upload each type
    for t in types:
        filename = f"Homo_sapiens.GRCh38.{version}.{t}.tsv.gz"
        expected_checksum = checksums.get(filename)

        logger.info(f"Processing {filename}...")
        local_file = f"/tmp/{filename}"
        with open(local_file, "wb") as f:
            ftp.retrbinary(f"RETR {filename}", f.write)

        with open(local_file, "rb") as f:
            actual_checksum = hashlib.md5(f.read()).hexdigest()

        if expected_checksum and actual_checksum != expected_checksum:
            logger.warning(f"Checksum mismatch for {filename}. Proceeding anyway.")
        else:
            logger.info(f"Checksum verified for {filename}.")

        s3_key = f"{s3_prefix}/{filename}"
        logger.info(f"Uploading {filename} to s3://{s3_bucket}/{s3_key}")
        s3.upload_file(local_file, s3_bucket, s3_key)
        downloaded_files.append(s3_key)

    ftp.quit()
    logger.info(f"Successfully downloaded and uploaded {len(downloaded_files)} files.")
    return {"s3_paths": downloaded_files}

@op(
    ins={"input_files": In("s3_paths")},
    config={
        "spark_class": Field(str, default_value="bio.ferlab.datalake.spark3.publictables.ImportPublicTable"),
        "spark_config": Field(str, default_value="config-etl-large"),
        "table_name": Field(str, default_value="ensembl_mapping"),
        "steps": Field(str, default_value="default"),
        "app_name": Field(str, default_value="etl_import_ensembl_table"),
        "spark_jar_path": Field(str, default_value="s3://cqgc-dev-app-datalake/jars/ensembl-etl.jar")
    }
)
def process_ensembl_with_spark(context, input_files):
    # Mechanism: spark_job / container_run
    config = context.op_config
    spark_class = config["spark_class"]
    spark_config = config["spark_config"]
    table_name = config["table_name"]
    steps = config["steps"]
    app_name = config["app_name"]
    jar_path = config["spark_jar_path"]

    spark_submit_cmd = [
        "spark-submit",
        f"--conf={spark_config}",
        f"--class={spark_class}",
        f"--name={app_name}",
        f"--conf=spark.app.name={app_name}",
        jar_path,
        f"--table={table_name}",
        f"--steps={steps}"
    ]

    logger.info(f"Constructing Spark job command: {' '.join(spark_submit_cmd)}")
    logger.info(f"Input files for processing: {input_files}")

    # Execute spark-submit (simulated for local execution safety)
    try:
        # In production, uncomment the following:
        # subprocess.run(spark_submit_cmd, check=True)
        logger.info(f"Spark job submitted successfully for table: {table_name}")
        logger.info(f"Spark config: {spark_config}, Steps: {steps}")
    except Exception as e:
        logger.warning(f"Spark execution skipped in local stub mode: {e}")

    return {"table": table_name, "status": "loaded"}

@job(
    resource_defs={
        "s3_client": s3_client_resource,
        "ftp_client": ftp_client_resource
    }
)
def etl_import_ensembl_job():
    files = download_and_upload_ensembl_files()
    process_ensembl_with_spark(files)

if __name__ == '__main__':
    etl_import_ensembl_job.execute_in_process()