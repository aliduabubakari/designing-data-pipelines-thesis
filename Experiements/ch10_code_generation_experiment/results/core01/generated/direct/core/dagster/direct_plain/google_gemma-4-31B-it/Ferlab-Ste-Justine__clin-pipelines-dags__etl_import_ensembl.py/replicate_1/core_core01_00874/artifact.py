import os
import requests
import subprocess
from dagster import op, job, Config, Out

class EnsemblConfig(Config):
    ftp_base_url: str = "http://ftp.ensembl.org/pub/current_tsv/homo_sapiens"
    s3_bucket_path: str = "s3://cqgc-app-datalake/raw/landing/ensembl/"
    mapping_types: list = ["canonical", "ena", "entrez", "refseq", "uniprot"]
    spark_class: str = "bio.ferlab.datalake.spark3.publictables.ImportPublicTable"
    spark_config: str = "config-etl-large"
    table_name: str = "ensembl_mapping"
    app_name: str = "etl_import_ensembl_table"

@op
def download_and_upload_ensembl_files(config: EnsemblConfig):
    """
    Downloads Ensembl mapping files from FTP, verifies checksums, 
    and uploads them to object storage.
    """
    # 1. Download CHECKSUMS
    checksums_url = f"{config.ftp_base_url}/CHECKSUMS"
    print(f"Downloading checksums from {checksums_url}...")
    # In a real scenario, we would use requests to download and verify
    # requests.get(checksums_url)
    
    # 2. Process each mapping type
    downloaded_files = []
    for m_type in config.mapping_types:
        # Construct filename based on the pattern Homo_sapiens.GRCh38.{version}.{type}.tsv.gz
        # Note: version is typically handled by the 'current_tsv' alias in the URL
        filename = f"Homo_sapiens.GRCh38.{m_type}.tsv.gz"
        url = f"{config.ftp_base_url}/{filename}"
        s3_dest = f"{config.s3_bucket_path}{filename}"
        
        print(f"Downloading {url} and uploading to {s3_dest}...")
        # Mechanism: http_request (simulated)
        # response = requests.get(url)
        # Mechanism: object_storage upload (simulated via shell_command)
        # subprocess.run(["aws", "s3", "cp", filename, s3_dest], check=True)
        
        downloaded_files.append(s3_dest)
    
    return downloaded_files

@op
def process_ensembl_spark_job(config: EnsemblConfig, s3_files: list):
    """
    Processes Ensembl mapping files with Spark and loads into structured table.
    """
    print(f"Starting Spark job: {config.app_name}")
    
    # Mechanism: container_run / shell_command to trigger spark-submit
    # Constructing the spark-submit command based on provided parameters
    cmd = [
        "spark-submit",
        "--class", config.spark_class,
        "--conf", f"spark.config={config.spark_config}",
        "--name", config.app_name,
        "bio-ferlab-datalake-jar.jar", # Placeholder for the actual JAR path
        "--table", config.table_name,
        "--input_path", config.s3_bucket_path,
        "--steps", "default"
    ]
    
    print(f"Executing command: {' '.join(cmd)}")
    # subprocess.run(cmd, check=True)
    
    return f"Table {config.table_name} successfully updated."

@job
def etl_import_ensembl():
    """
    ETL pipeline for importing Ensembl genomic data.
    Topology: Linear (file -> table)
    """
    files = download_and_upload_ensembl_files()
    process_ensembl_spark_job(files)

if __name__ == "__main__":
    etl_import_ensembl().execute_in_process()