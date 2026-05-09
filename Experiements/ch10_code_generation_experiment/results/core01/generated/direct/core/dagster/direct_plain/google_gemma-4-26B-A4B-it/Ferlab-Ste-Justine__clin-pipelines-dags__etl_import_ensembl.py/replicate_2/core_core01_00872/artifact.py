import os
import subprocess
import requests
from dagster import op, job, Config, Output, DynamicOutput, Dynamic

class DownloadEnsemblConfig(Config):
    ftp_base_url: str = "http://ftp.ensembl.org/pub/current_tsv/homo_sapiens"
    s3_bucket: str = "cqgc-prod-app-datalake"
    file_types: list[str] = ["canonical", "ena", "entrez", "refseq", "uniprot"]

class SparkProcessingConfig(Config):
    spark_class: str = "bio.ferlab.datalake.spark3.publictables.ImportPublicTable"
    spark_config: str = "config-etl-large"
    table_name: str = "ensembl_mapping"
    steps: str = "default"
    app_name: str = "etl_import_ensembl_table"

@op
def download_ensembl_files(config: DownloadEnsemblConfig) -> DynamicOutput:
    """
    Downloads Ensembl mapping files from FTP and uploads to object storage.
    In a real production environment, this would use boto3 for S3 uploads.
    """
    # In a real scenario, we would first fetch the CHECKSUMS file to determine the {version}
    # For this implementation, we assume a version is detected or provided.
    version = "110"  # Example version
    
    for file_type in config.file_types:
        filename = f"Homo_sapiens.GRCh38.{version}.{file_type}.tsv.gz"
        url = f"{config.ftp_base_url}/{filename}"
        s3_path = f"raw/landing/ensembl/{filename}"
        
        print(f"Downloading {url}...")
        # Mechanism: http_request (simulated via requests)
        # response = requests.get(url)
        
        print(f"Uploading {filename} to s3://{config.s3_bucket}/{s3_path}")
        # Mechanism: shell_command (simulated via aws s3 cp)
        # subprocess.run(["aws", "s3", "cp", filename, f"s3://{config.s3_bucket}/{s3_path}"])
        
        yield DynamicOutput(s3_path, mapping_key=file_type)

@op
def process_ensembl_with_spark(config: SparkProcessingConfig, s3_path: str):
    """
    Processes Ensembl mapping files with Spark and loads into structured table.
    Mechanism: spark_job (simulated via shell command/container run)
    """
    print(f"Starting Spark job: {config.app_name}")
    print(f"Using Spark Class: {config.spark_class}")
    print(f"Processing file: {s3_path}")
    
    # Constructing a mock spark-submit command
    # In a real Kubernetes environment, this might be a container_run mechanism
    cmd = [
        "spark-submit",
        "--conf", f"spark.config={config.spark_config}",
        "--class", config.spark_class,
        "--name", config.app_name,
        "--args", f"--table {config.table_name} --input {s3_path} --steps {config.steps}",
        "etl-spark-package.jar"
    ]
    
    print(f"Executing command: {' '.join(cmd)}")
    # subprocess.run(cmd, check=True)
    
    return f"Table {config.table_name} updated successfully."

@job
def etl_import_ensembl():
    """
    ETL pipeline for importing Ensembl genomic data from FTP to object storage and processing with Spark.
    """
    # Step 1: Download files (returns dynamic outputs for each file type)
    downloaded_files = download_ensembl_files()
    
    # Step 2: Process each file with Spark
    # Note: In Dagster, mapping over dynamic outputs creates parallel branches
    process_ensembl_with_spark(downloaded_files)

if __name__ == "__main__":
    etl_import_ensembl.execute_in_process()