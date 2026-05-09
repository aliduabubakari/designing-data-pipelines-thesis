import subprocess
import requests
import os
from typing import List
from prefect import flow, task

# Constants
FTP_BASE_URL = "http://ftp.ensembl.org/pub/current_tsv/homo_sapiens"
S3_BUCKET_PATH = "raw/landing/ensembl/"
FILE_TYPES = ["canonical", "ena", "entrez", "refseq", "uniprot"]
CHECKSUM_FILE = "CHECKSUMS"

@task
def download_and_upload_ensembl_file(file_type: str):
    """
    Downloads a specific Ensembl mapping file and uploads it to object storage.
    Mechanism: http_request / shell_command (simulated via requests and aws cli)
    """
    # In a real scenario, we would first parse the CHECKSUMS file to find the current version
    # For this implementation, we target the 'current_tsv' path as per pipeline description
    filename = f"Homo_sapiens.GRCh38.{file_type}.tsv.gz"
    url = f"{FTP_BASE_URL}/{filename}"
    
    print(f"Downloading {filename} from {url}...")
    response = requests.get(url, stream=True)
    response.raise_for_status()
    
    local_path = f"/tmp/{filename}"
    with open(local_path, 'wb') as f:
        for chunk in response.iter_content(chunk_size=8192):
            f.write(chunk)
            
    print(f"Uploading {filename} to {S3_BUCKET_PATH}...")
    # Mechanism: shell_command to upload to S3-compatible storage
    s3_dest = f"s3://cqgc-app-datalake/{S3_BUCKET_PATH}{filename}"
    subprocess.run(["aws", "s3", "cp", local_path, s3_dest], check=True)
    
    # Cleanup
    os.remove(local_path)
    return s3_dest

@task
def run_spark_import_job():
    """
    Processes Ensembl mapping files with Spark and loads into structured table.
    Mechanism: container_run (via spark-submit)
    """
    print("Starting Spark job: ImportPublicTable...")
    
    # Constructing the spark-submit command based on pipeline parameters
    cmd = [
        "spark-submit",
        "--class", "bio.ferlab.datalake.spark3.publictables.ImportPublicTable",
        "--conf", "spark.config=config-etl-large",
        "--name", "etl_import_ensembl_table",
        # Assuming the jar is available in the environment
        "bio-ferlab-datalake-spark.jar", 
        "--table_name", "ensembl_mapping",
        "--steps", "default",
        "--input_path", f"s3://cqgc-app-datalake/{S3_BUCKET_PATH}"
    ]
    
    # In a real K8s environment, this would be a Prefect KubernetesRun or a subprocess call to a cluster
    result = subprocess.run(cmd, capture_output=True, text=True)
    
    if result.returncode != 0:
        raise RuntimeError(f"Spark job failed: {result.stderr}")
        
    print("Spark job completed successfully. Table 'ensembl_mapping' updated.")
    return "ensembl_mapping"

@flow(name="etl_import_ensembl")
def etl_import_ensembl_flow():
    """
    ETL pipeline for importing Ensembl genomic data.
    Topology: Linear (Files -> Table)
    """
    # Step 1: Download and upload files in parallel
    # Using .submit() for parallelism as per constraints
    futures = []
    for f_type in FILE_TYPES:
        futures.append(download_and_upload_ensembl_file.submit(f_type))
    
    # Gather results to ensure all files are uploaded before proceeding to Spark
    uploaded_files = [f.result() for f in futures]
    print(f"Successfully uploaded: {uploaded_files}")
    
    # Step 2: Process files into table
    # Dependency: table depends on file
    table_result = run_spark_import_job()
    
    return table_result

if __name__ == "__main__":
    # Scheduling: This flow is marked as 'manual'. 
    # To schedule, create a Prefect Deployment: 
    # prefect deployment build ./module.py:etl_import_ensembl_flow -n manual-run
    etl_import_ensembl_flow()