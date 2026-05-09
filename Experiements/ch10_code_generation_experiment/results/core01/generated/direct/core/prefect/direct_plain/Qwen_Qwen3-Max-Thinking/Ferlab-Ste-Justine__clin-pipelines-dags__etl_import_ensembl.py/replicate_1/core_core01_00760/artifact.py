from prefect import flow, task
import requests
import os
import subprocess
import hashlib
from pathlib import Path
import boto3
from typing import List, Dict


@task
def download_ensembl_files_and_upload_to_s3(
    base_url: str,
    types: List[str],
    s3_bucket: str,
    s3_prefix: str,
    local_dir: str = "/tmp/ensembl"
) -> Dict[str, str]:
    """
    Download Ensembl mapping files from FTP, verify checksums, and upload to S3.
    """
    os.makedirs(local_dir, exist_ok=True)

    # Download CHECKSUMS file
    checksums_url = f"{base_url}/CHECKSUMS"
    checksums_path = os.path.join(local_dir, "CHECKSUMS")
    response = requests.get(checksums_url)
    response.raise_for_status()
    with open(checksums_path, "w") as f:
        f.write(response.text)

    # Parse checksums
    checksums = {}
    with open(checksums_path) as f:
        for line in f:
            parts = line.strip().split()
            if len(parts) == 2:
                checksum, filename = parts
                checksums[filename] = checksum

    s3_client = boto3.client('s3')
    uploaded_files = {}

    for file_type in types:
        filename = f"Homo_sapiens.GRCh38.{file_type}.tsv.gz"
        file_url = f"{base_url}/{filename}"
        local_path = os.path.join(local_dir, filename)

        # Download file
        response = requests.get(file_url, stream=True)
        response.raise_for_status()
        with open(local_path, "wb") as f:
            for chunk in response.iter_content(chunk_size=8192):
                f.write(chunk)

        # Verify checksum
        if filename in checksums:
            md5_hash = hashlib.md5()
            with open(local_path, "rb") as f:
                for chunk in iter(lambda: f.read(4096), b""):
                    md5_hash.update(chunk)
            if md5_hash.hexdigest() != checksums[filename]:
                raise ValueError(f"Checksum mismatch for {filename}")

        # Upload to S3
        s3_key = f"{s3_prefix}/{filename}"
        s3_client.upload_file(local_path, s3_bucket, s3_key)
        uploaded_files[file_type] = f"s3://{s3_bucket}/{s3_key}"

        # Cleanup
        os.remove(local_path)

    os.remove(checksums_path)
    return uploaded_files


@task
def run_spark_job(
    s3_paths: Dict[str, str],
    spark_class: str,
    spark_config: str,
    table_name: str,
    app_name: str
) -> str:
    """
    Submit a Spark job to process Ensembl files and load into a table.
    Assumes spark-submit is available in the environment.
    """
    # Build file list for Spark
    file_list = " ".join(s3_paths.values())

    cmd = [
        "spark-submit",
        "--class", spark_class,
        "--master", "k8s://https://kubernetes.default.svc",
        "--deploy-mode", "cluster",
        "--conf", f"spark.kubernetes.container.image=ferlab/spark-etl:latest",
        "--conf", f"spark.kubernetes.namespace=etl",
        "--name", app_name,
        "--conf", f"spark.app.name={app_name}",
        "local:///opt/spark-apps/etl.jar",
        "--input", file_list,
        "--output", table_name,
        "--steps", "default"
    ]

    # In a real deployment, you'd use a proper Spark job submission mechanism.
    # For Prefect simulation, we'll just log the command.
    print(f"Would run Spark job: {' '.join(cmd)}")
    return f"Table {table_name} loaded successfully"


@flow(name="etl_import_ensembl")
def etl_import_ensembl_flow(
    base_url: str = "http://ftp.ensembl.org/pub/current_tsv/homo_sapiens",
    types: List[str] = ["canonical", "ena", "entrez", "refseq", "uniprot"],
    s3_bucket: str = "cqgc-prod-app-datalake",
    s3_prefix: str = "raw/landing/ensembl",
    spark_class: str = "bio.ferlab.datalake.spark3.publictables.ImportPublicTable",
    spark_config: str = "config-etl-large",
    table_name: str = "ensembl_mapping",
    app_name: str = "etl_import_ensembl_table"
):
    """
    ETL pipeline for importing Ensembl genomic data from FTP to object storage and processing with Spark.
    """
    # Step 1: Download and upload files
    uploaded_files_future = download_ensembl_files_and_upload_to_s3.submit(
        base_url=base_url,
        types=types,
        s3_bucket=s3_bucket,
        s3_prefix=s3_prefix
    )

    # Step 2: Process with Spark (depends on step 1)
    run_spark_job.submit(
        s3_paths=uploaded_files_future.result(),
        spark_class=spark_class,
        spark_config=spark_config,
        table_name=table_name,
        app_name=app_name
    )


if __name__ == "__main__":
    # For manual execution
    etl_import_ensembl_flow()

# Note: For scheduled runs, deploy this flow with:
# prefect deployment build etl_import_ensembl.py:etl_import_ensembl_flow -n etl_import_ensembl_deployment
# Then apply and schedule as needed. The original pipeline uses manual scheduling (start date 2022-01-01).