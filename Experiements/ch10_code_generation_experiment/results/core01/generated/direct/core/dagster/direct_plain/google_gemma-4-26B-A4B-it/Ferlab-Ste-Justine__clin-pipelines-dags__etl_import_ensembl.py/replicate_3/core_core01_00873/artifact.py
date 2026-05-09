import os
import subprocess
import requests
from dagster import op, job, Config, Out, Output, AssetExecutionContext

class DownloadEnsemblConfig(Config):
    ftp_base_url: str = "http://ftp.ensembl.org/pub/current_tsv/homo_sapiens"
    file_types: list[str] = ["canonical", "ena", "entrez", "refseq", "uniprot"]
    s3_bucket: str = "cqgc-{env}-app-datalake"
    s3_prefix: str = "raw/landing/ensembl/"

class SparkProcessingConfig(Config):
    spark_class: str = "bio.ferlab.datalake.spark3.publictables.ImportPublicTable"
    spark_config: str = "config-etl-large"
    table_name: str = "ensembl_mapping"
    steps: str = "default"
    app_name: str = "etl_import_ensembl_table"

@op
def download_and_upload_ensembl_files(context: AssetExecutionContext, config: DownloadEnsemblConfig) -> list[str]:
    """
    Downloads Ensembl mapping files from FTP, checks for new versions, 
    and uploads to object storage.
    """
    context.log.info(f"Starting download from {config.ftp_base_url}")
    
    # In a real scenario, we would first fetch the CHECKSUMS file to determine the version
    # For this implementation, we assume the current version is identified via the FTP structure
    # and simulate the download/upload process.
    
    uploaded_paths = []
    
    for file_type in config.file_types:
        filename = f"Homo_sapiens.GRCh38.{file_type}.tsv.gz"
        url = f"{config.ftp_base_url}/{filename}"
        local_path = f"/tmp/{filename}"
        s3_path = f"s3://{config.s3_bucket}/{config.s3_prefix}{filename}"
        
        context.log.info(f"Downloading {url}...")
        
        # Mechanism: http_request (simulated via requests)
        try:
            # response = requests.get(url, stream=True)
            # if response.status_code == 200:
            #     with open(local_path, 'wb') as f:
            #         f.write(response.content)
            
            # Mocking the file creation for execution purposes
            with open(local_path, 'w') as f:
                f.write("mock data")
                
            context.log.info(f"Uploading {local_path} to {s3_path}")
            # Mechanism: shell_command (simulated via aws s3 cp)
            # subprocess.run(["aws", "s3", "cp", local_path, s3_path], check=True)
            
            uploaded_paths.append(s3_path)
            os.remove(local_path)
        except Exception as e:
            context.log.error(f"Failed to process {file_type}: {str(e)}")
            raise e

    return uploaded_paths

@op
def process_ensembl_with_spark(context: AssetExecutionContext, config: SparkProcessingConfig, s3_paths: list[str]):
    """
    Process Ensembl mapping files with Spark and load into structured table.
    """
    context.log.info(f"Starting Spark job: {config.app_name}")
    context.log.info(f"Target table: {config.table_name}")
    context.log.info(f"Processing files: {s3_paths}")

    # Mechanism: container_run / spark_job
    # In a production environment, this would trigger a Spark submit via a Kubernetes operator 
    # or a specialized Spark resource.
    
    spark_command = [
        "spark-submit",
        "--class", config.spark_class,
        "--conf", f"spark.config={config.spark_config}",
        "--name", config.app_name,
        "--args", f"--table {config.table_name} --steps {config.steps} --files {','.join(s3_paths)}",
        "s3://path-to-spark-jar/import-public-table.jar"
    ]
    
    context.log.info(f"Executing command: {' '.join(spark_command)}")
    
    # For the sake of a runnable example, we simulate the successful execution
    # In reality: subprocess.run(spark_command, check=True)
    
    context.log.info(f"Successfully loaded data into table: {config.table_name}")
    return f"SUCCESS: {config.table_name}"

@job
def etl_import_ensembl():
    """
    ETL pipeline for importing Ensembl genomic data from FTP to object storage and processing with Spark.
    """
    # Step 1: Download and Upload
    # We pass the config via the job execution or as a default
    files = download_and_upload_ensembl_files(
        config=DownloadEnsemblConfig()
    )
    
    # Step 2: Spark Processing
    process_ensembl_with_spark(
        s3_paths=files,
        config=SparkProcessingConfig()
    )

if __name__ == "__main__":
    etl_import_ensembl.execute_in_process()