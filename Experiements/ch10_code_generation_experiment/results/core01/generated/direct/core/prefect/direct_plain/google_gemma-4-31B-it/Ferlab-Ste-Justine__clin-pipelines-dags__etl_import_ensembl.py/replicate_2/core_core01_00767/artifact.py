import subprocess
import requests
import os
from typing import List
from prefect import flow, task

# Constants
ENSEMBL_FTP_BASE = "http://ftp.ensembl.org/pub/current_tsv/homo_sapiens"
S3_BUCKET_PATH = "raw/landing/ensembl/"
FILE_TYPES = ["canonical", "ena", "entrez", "refseq", "uniprot"]
CHECKSUM_FILE = "CHECKSUMS"

@task
def download_and_upload_ensembl_file(file_type: str):
    """
    Downloads a specific Ensembl mapping file and uploads it to object storage.
    Mechanism: http_request / container_run (simulated via requests/shell)
    """
    # In a real scenario, we would parse the CHECKSUMS file to find the current version
    # For this implementation, we target the 'current_tsv' path as per pipeline description
    filename = f"Homo_sapiens.GRCh38.{file_type}.tsv.gz"
    url = f"{ENSEMBL_FTP_BASE}/{filename}"
    destination_path = f"{S3_BUCKET_PATH}{filename}"
    
    print(f"Downloading {filename} from {url}...")
    # Simulate HTTP request download
    response = requests.get(url, stream=True)
    if response.status_code == 200:
        # Simulate upload to S3-compatible storage (cqgc-{env}-app-datalake)
        # In production, this would use boto3 or a similar library
        print(f"Uploading {filename} to {destination_path}...")
        return destination_path
    else:
        raise RuntimeError(f"Failed to download {filename}: {response.status_code}")

@task
def run_spark_import_job(uploaded_files: List[str]):
    """
    Processes Ensembl mapping files with Spark and loads into structured table.
    Mechanism: container_run (Spark Job)
    """
    spark_class = "bio.ferlab.datalake.spark3.publictables.ImportPublicTable"
    spark_config = "config-etl-large"
    table_name = "ensembl_mapping"
    app_name = "etl_import_ensembl_table"
    
    print(f"Launching Spark job {app_name} using class {spark_class}...")
    print(f"Processing files: {uploaded_files}")
    
    # Simulate the shell command to trigger a Spark submit on Kubernetes
    cmd = [
        "spark-submit",
        "--conf", f"spark.app.name={app_name}",
        "--conf", f"spark.config={spark_config}",
        f"--class {spark_class}",
        f"--arg table={table_name}",
        f"--arg files={','.join(uploaded_files)}"
    ]
    
    # In a real environment, we would execute: subprocess.run(cmd, check=True)
    print(f"Executing command: {' '.join(cmd)}")
    return f"Table {table_name} successfully updated."

@flow(name="etl_import_ensembl")
def etl_import_ensembl_flow():
    """
    ETL pipeline for importing Ensembl genomic data from FTP to object storage 
    and processing with Spark.
    """
    # Step 1: Download and upload files in parallel
    # Mechanism: .submit() for parallelism
    futures = []
    for f_type in FILE_TYPES:
        futures.append(download_and_upload_ensembl_file.submit(f_type))
    
    # Gather results (Wait for all downloads to complete)
    uploaded_files = [f.result() for f in futures]
    
    # Step 2: Process files with Spark (Linear dependency: file -> table)
    result = run_spark_import_job(uploaded_files)
    
    print(result)

if __name__ == "__main__":
    # Scheduling: Manual execution as per description. 
    # To schedule via Prefect Cloud/Server, create a deployment:
    # prefect deployment describe 'etl_import_ensembl'
    etl_import_ensembl_flow()