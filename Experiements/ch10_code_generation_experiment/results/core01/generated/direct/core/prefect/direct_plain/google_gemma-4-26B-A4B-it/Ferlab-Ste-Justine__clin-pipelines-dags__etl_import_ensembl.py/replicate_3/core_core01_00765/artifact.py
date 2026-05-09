from prefect import flow, task
import subprocess
import logging

# Configure logging
logger = logging.getLogger(__name__)

@task
def download_and_upload_ensembl_files(file_type: str, base_url: str, s3_bucket: str):
    """
    Mechanism: python_callable (simulated via shell/requests logic)
    Downloads Ensembl mapping files from FTP and uploads to S3.
    """
    # In a real production environment, this would use requests/boto3 or a specialized utility
    # For this implementation, we simulate the command-line logic described
    version = "current"  # In practice, this would be parsed from the CHECKSUMS file
    filename = f"Homo_sapiens.GRCh38.{version}.{file_type}.tsv.gz"
    remote_path = f"{base_url}/{filename}"
    s3_destination = f"s3://{s3_bucket}/raw/landing/ensembl/{filename}"
    
    logger.info(f"Downloading {remote_path} and uploading to {s3_destination}")
    
    # Simulating the shell command for download and upload
    # command = f"wget {remote_path} && aws s3 cp {filename} {s3_destination}"
    # subprocess.run(command, shell=True, check=True)
    
    return s3_destination

@task
def run_spark_import_job(s3_path: str, table_name: str):
    """
    Mechanism: spark_job (simulated via container_run/shell_command)
    Processes Ensembl mapping files with Spark and loads into structured table.
    """
    # Parameters provided in the description
    spark_class = "bio.ferlab.datalake.spark3.publictables.ImportPublicTable"
    spark_config = "config-etl-large"
    app_name = "etl_import_ensembl_table"
    
    logger.info(f"Starting Spark job: {app_name}")
    logger.info(f"Processing file: {s3_path}")
    logger.info(f"Target table: {table_name}")

    # Simulating the spark-submit command
    spark_command = [
        "spark-submit",
        "--class", spark_class,
        "--conf", f"spark.config={spark_config}",
        "--name", app_name,
        s3_path,
        "--table", table_name,
        "--steps", "default"
    ]
    
    # In a real K8s environment, this might be a call to a Kubernetes operator or a container runner
    logger.info(f"Executing command: {' '.join(spark_command)}")
    
    # Simulate successful execution
    return True

@flow(name="etl_import_ensembl")
def etl_import_ensembl_flow():
    """
    ETL pipeline for importing Ensembl genomic data from FTP to object storage and processing with Spark.
    """
    # Configuration
    ftp_base_url = "http://ftp.ensembl.org/pub/current_tsv/homo_sapiens"
    s3_bucket = "cqgc-prod-app-datalake"  # Assuming 'prod' for the example env
    file_types = ["canonical", "ena", "entrez", "refseq", "uniprot"]
    target_table = "ensembl_mapping"

    # Step 1: Download and Upload (Parallel execution)
    # We use .submit() to run the downloads in parallel
    s3_paths = []
    for f_type in file_types:
        future = download_and_upload_ensembl_files.submit(
            file_type=f_type, 
            base_url=ftp_base_url, 
            s3_bucket=s3_bucket
        )
        s3_paths.append(future)

    # Wait for all downloads to complete and gather results
    # This acts as a gate before the Spark processing
    downloaded_files = [path.result() for path in s3_paths]

    # Step 2: Process with Spark
    # The description implies processing the files into the table.
    # Since Spark jobs often handle multiple files, we pass the list or trigger per file.
    # Given the 'linear' topology pattern, we process the batch.
    for s3_path in downloaded_files:
        run_spark_import_job.submit(
            s3_path=s3_path,
            table_name=target_table
        )

# Deployment Scheduling Note:
# This flow is intended for manual execution as per the description.
# To automate, a Prefect Deployment should be created with a Cron or Interval schedule.

if __name__ == "__main__":
    # Execution model: batch
    etl_import_ensembl_flow()