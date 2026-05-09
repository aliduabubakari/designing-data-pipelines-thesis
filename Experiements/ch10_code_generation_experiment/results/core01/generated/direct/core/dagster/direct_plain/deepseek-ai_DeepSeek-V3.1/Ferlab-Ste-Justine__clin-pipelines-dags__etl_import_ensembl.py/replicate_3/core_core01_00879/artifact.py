from dagster import op, job, Nothing
import requests
import boto3
import subprocess
from typing import List

@op
def download_ensembl_files() -> List[str]:
    """Download Ensembl mapping files from FTP and upload to S3."""
    base_url = "http://ftp.ensembl.org/pub/current_tsv/homo_sapiens"
    types = ["canonical", "ena", "entrez", "refseq", "uniprot"]
    downloaded_files = []
    
    # Download CHECKSUMS file
    checksums_url = f"{base_url}/CHECKSUMS"
    checksums_response = requests.get(checksums_url)
    with open("CHECKSUMS", "wb") as f:
        f.write(checksums_response.content)
    
    # Download each type file
    for file_type in types:
        filename = f"Homo_sapiens.GRCh38.{{version}}.{file_type}.tsv.gz"
        file_url = f"{base_url}/{filename}"
        response = requests.get(file_url)
        local_path = f"/tmp/{filename}"
        with open(local_path, "wb") as f:
            f.write(response.content)
        downloaded_files.append(local_path)
        
        # Upload to S3
        s3_client = boto3.client('s3')
        s3_key = f"raw/landing/ensembl/{filename}"
        s3_client.upload_file(local_path, "cqgc-dev-app-datalake", s3_key)
    
    return downloaded_files

@op
def process_with_spark(_: List[str]) -> Nothing:
    """Process Ensembl mapping files with Spark."""
    spark_command = [
        "spark-submit",
        "--class", "bio.ferlab.datalake.spark3.publictables.ImportPublicTable",
        "--master", "k8s://https://kubernetes.default.svc",
        "--deploy-mode", "cluster",
        "--conf", "spark.executor.instances=2",
        "--conf", "spark.executor.memory=4G",
        "--conf", "spark.driver.memory=2G",
        "--name", "etl_import_ensembl_table",
        "datalake.jar",
        "--table_name", "ensembl_mapping",
        "--steps", "default"
    ]
    subprocess.run(spark_command, check=True)

@job
def etl_import_ensembl():
    process_with_spark(download_ensembl_files())

if __name__ == "__main__":
    etl_import_ensembl.execute_in_process()