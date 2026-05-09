import os
import subprocess
import requests
from dagster import job, op, get_dagster_logger


@op
def download_ensembl_files_and_upload_to_s3():
    """
    Download Ensembl mapping files from FTP, verify checksums, and upload to S3.
    """
    logger = get_dagster_logger()
    base_url = "http://ftp.ensembl.org/pub/current_tsv/homo_sapiens"
    types = ["canonical", "ena", "entrez", "refseq", "uniprot"]
    local_dir = "/tmp/ensembl"
    os.makedirs(local_dir, exist_ok=True)

    # Download CHECKSUMS
    checksums_url = f"{base_url}/CHECKSUMS"
    checksums_path = os.path.join(local_dir, "CHECKSUMS")
    logger.info(f"Downloading {checksums_url} to {checksums_path}")
    response = requests.get(checksums_url, stream=True)
    response.raise_for_status()
    with open(checksums_path, "wb") as f:
        for chunk in response.iter_content(chunk_size=8192):
            f.write(chunk)

    # Load checksums into dict
    checksums = {}
    with open(checksums_path) as f:
        for line in f:
            parts = line.strip().split()
            if len(parts) == 2:
                checksum, filename = parts
                checksums[filename] = checksum

    # Download each file and verify checksum
    for t in types:
        filename = f"Homo_sapiens.GRCh38.{t}.tsv.gz"
        file_url = f"{base_url}/{filename}"
        local_path = os.path.join(local_dir, filename)
        logger.info(f"Downloading {file_url} to {local_path}")
        response = requests.get(file_url, stream=True)
        response.raise_for_status()
        with open(local_path, "wb") as f:
            for chunk in response.iter_content(chunk_size=8192):
                f.write(chunk)

        # Verify checksum
        if filename in checksums:
            # Compute md5
            result = subprocess.run(["md5sum", local_path], capture_output=True, text=True)
            computed_md5 = result.stdout.split()[0]
            expected_md5 = checksums[filename]
            if computed_md5 != expected_md5:
                raise RuntimeError(f"Checksum mismatch for {filename}")
        else:
            logger.warning(f"No checksum found for {filename}")

        # Upload to S3 (simulate with aws cli; in real use, use boto3 or resource)
        s3_path = f"s3://cqgc-{os.getenv('ENV', 'dev')}-app-datalake/raw/landing/ensembl/{filename}"
        logger.info(f"Uploading {local_path} to {s3_path}")
        subprocess.run(["aws", "s3", "cp", local_path, s3_path], check=True)


@op
def process_ensembl_files_with_spark():
    """
    Run Spark job to process Ensembl files into ensembl_mapping table.
    """
    logger = get_dagster_logger()
    spark_class = "bio.ferlab.datalake.spark3.publictables.ImportPublicTable"
    app_name = "etl_import_ensembl_table"
    table_name = "ensembl_mapping"
    config = "config-etl-large"

    # In real deployment, this would submit to Kubernetes or EMR
    # Here we simulate with a shell command
    cmd = [
        "spark-submit",
        "--class", spark_class,
        "--master", "k8s://https://kubernetes.default.svc",
        "--conf", f"spark.app.name={app_name}",
        "--conf", f"spark.kubernetes.container.image=ferlab/etl-spark:latest",
        "--conf", f"spark.sql.catalog.datalake.table={table_name}",
        "--conf", f"spark.executor.config={config}",
        "etl-spark-app.jar",
        "--steps", "default"
    ]
    logger.info(f"Running Spark job: {' '.join(cmd)}")
    result = subprocess.run(cmd, capture_output=True, text=True)
    if result.returncode != 0:
        logger.error(f"Spark job failed: {result.stderr}")
        raise RuntimeError("Spark job failed")
    logger.info("Spark job completed successfully")


@job
def etl_import_ensembl():
    process_ensembl_files_with_spark(download_ensembl_files_and_upload_to_s3())


if __name__ == "__main__":
    etl_import_ensembl.execute_in_process()