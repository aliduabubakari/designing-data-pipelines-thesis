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
    # In a real scenario, we would first parse the CHECKSUMS file to find the current version
    # For this implementation, we target the 'current_tsv' path as per pipeline description
    filename = f"Homo_sapiens.GRCh38.{file_type}.tsv.gz"
    url = f"{ENSEMBL_FTP_BASE}/{filename}"
    destination_path = f"{S3_BUCKET_PATH}{filename}"
    
    print(f"Downloading {filename} from {url}...")
    response = requests.get(url, stream=True)
    response.raise_for_status()
    
    # Simulate upload to S3-compatible storage (cqgc-{env}-app-datalake)
    # In production, this would use boto3 or a similar SDK
    print(f"Uploading {filename} to {destination_path}...")
    
    # Mocking the upload process
    return destination_path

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
    print(f"Loading data into table: {table_name} with config {spark_config}")
    
    # Simulate shell command to trigger spark-submit on Kubernetes
    cmd = [
        "spark-submit", 
        "--class", spark_class, 
        "--conf", f"spark.app.name={app_name}",
        "--conf", f"spark.etl.config={spark_config}",
        "s3://datalake/jars/import-public-table.jar",
        f"--table={table_name}",
        f"--files={','.join(uploaded_files)}"
    ]
    
    # In a real environment, we would use subprocess.run(cmd)
    # subprocess.run(cmd, check=True)
    print(f"Executed command: {' '.join(cmd)}")
    
    return f"Table {table_name} successfully updated."

@flow(name="etl_import_ensembl")
def etl_import_ensembl_flow():
    """
    ETL pipeline for importing Ensembl genomic data from FTP to object storage 
    and processing with Spark.
    """
    # Step 1: Parallel download and upload of mapping files
    # Using .submit() for parallelism as per constraints
    futures = []
    for f_type in FILE_TYPES:
        futures.append(download_and_upload_ensembl_file.submit(f_type))
    
    # Gather results (Wait for all downloads to complete)
    uploaded_files = [f.result() for f in futures]
    
    # Step 2: Process the files into a table (Linear dependency: file -> table)
    result = run_spark_import_job(uploaded_files)
    
    print(result)

if __name__ == "__main__":
    # Scheduling: Manual execution as per description. 
    # To schedule via Prefect, create a deployment: 
    # prefect deployment build etl_import_ensembl_flow.py:etl_import_ensembl_flow -n ensembl-import-deploy
    etl_import_ensembl_flow()