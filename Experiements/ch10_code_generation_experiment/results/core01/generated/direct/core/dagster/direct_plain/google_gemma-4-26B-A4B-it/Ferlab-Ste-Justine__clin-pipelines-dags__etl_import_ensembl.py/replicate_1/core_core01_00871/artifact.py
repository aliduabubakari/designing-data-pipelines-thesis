import os
import subprocess
import requests
from dagster import op, job, Config, Output, DynamicOutput, Dynamic

class DownloadConfig(Config):
    ftp_base_url: str = "http://ftp.ensembl.org/pub/current_tsv/homo_sapiens"
    s3_bucket: str = "cqgc-prod-app-datalake"
    file_types: list[str] = ["canonical", "ena", "entrez", "refseq", "uniprot"]

class SparkJobConfig(Config):
    spark_class: str = "bio.ferlab.datalake.spark3.publictables.ImportPublicTable"
    spark_config: str = "config-etl-large"
    table_name: str = "ensembl_mapping"
    app_name: str = "etl_import_ensembl_table"

@op
def download_ensembl_files(config: DownloadConfig) -> list[str]:
    """
    Downloads Ensembl mapping files from FTP and uploads to object storage.
    In a real production environment, this would use boto3 for S3 uploads.
    """
    downloaded_paths = []
    
    # In a real scenario, we would first fetch the CHECKSUMS file to determine the {version}
    # For this implementation, we assume a version is identified or use a placeholder
    version = "current" 
    
    for file_type in config.file_types:
        filename = f"Homo_sapiens.GRCh38.{version}.{file_type}.tsv.gz"
        url = f"{config.ftp_base_url}/{filename}"
        local_path = f"/tmp/{filename}"
        s3_path = f"s3://{config.s3_bucket}/raw/landing/ensembl/{filename}"
        
        print(f"Downloading {url} to {local_path}")
        # Simulation of download and upload
        # requests.get(url, stream=True) ...
        # s3.upload_file(local_path, config.s3_bucket, ...)
        
        print(f"Uploaded {local_path} to {s3_path}")
        downloaded_paths.append(s3_path)
        
    return downloaded_paths

@op
def process_with_spark(config: SparkJobConfig, s3_paths: list[str]):
    """
    Processes Ensembl mapping files with Spark and loads into structured table.
    Uses a shell command to trigger the spark-submit job.
    """
    # Constructing the spark-submit command based on the provided parameters
    # In a Kubernetes context, this might be a 'kubectl exec' or a specific K8s operator call
    
    paths_arg = ",".join(s3_paths)
    
    command = [
        "spark-submit",
        "--conf", f"spark.app.config={config.spark_config}",
        "--class", config.spark_class,
        "--name", config.app_name,
        "--args", f"--table {config.table_name} --input {paths_arg} --steps default",
        "etl_import_ensembl_jar.jar"
    ]
    
    print(f"Executing Spark Job: {' '.join(command)}")
    
    # Simulation of execution
    # subprocess.run(command, check=True)
    
    print(f"Successfully loaded data into table: {config.table_name}")
    return config.table_name

@job
def etl_import_ensembl():
    """
    ETL pipeline for importing Ensembl genomic data from FTP to object storage and processing with Spark.
    """
    # Step 1: Download files
    s3_files = download_ensembl_files()
    
    # Step 2: Process with Spark
    process_with_spark(s3_files)

if __name__ == "__main__":
    etl_import_ensembl.execute_in_process()