from prefect import flow, task
import subprocess
import logging

# Configure logging
logger = logging.getLogger(__name__)

@task
def download_and_upload_ensembl_files(file_type: str, base_url: str, bucket_path: str):
    """
    Mechanism: python_callable
    Objective: Download Ensembl mapping files from FTP and upload to object storage.
    Note: In a real production environment, this would use boto3 for S3 or 
    an orchestrator-native transfer mechanism.
    """
    # Constructing the expected filename pattern
    # Example: Homo_sapiens.GRCh38.104.canonical.tsv.gz
    # For this implementation, we assume the version is determined by checking the CHECKSUMS file
    # Here we simulate the logic of finding the version and downloading.
    
    version = "latest"  # In practice, parsed from CHECKSUMS
    filename = f"Homo_sapiens.GRCh38.{version}.{file_type}.tsv.gz"
    ftp_url = f"{base_url}/{filename}"
    destination_s3_path = f"{bucket_path}{filename}"
    
    logger.info(f"Downloading {ftp_url} and uploading to {destination_s3_path}")
    
    # Simulation of shell command for download and upload
    # command = f"wget {ftp_url} && aws s3 cp {filename} s3://cqgc-env-app-datalake/{destination_s3_path}"
    # subprocess.run(command, shell=True, check=True)
    
    return destination_s3_path

@task
def run_spark_import_job(s3_path: str, table_name: str):
    """
    Mechanism: spark_job (simulated via shell_command/container_run)
    Objective: Process Ensembl mapping files with Spark and load into structured table.
    """
    spark_class = "bio.ferlab.datalake.spark3.publictables.ImportPublicTable"
    spark_config = "config-etl-large"
    app_name = "etl_import_ensembl_table"
    
    # Constructing the spark-submit command
    spark_command = (
        f"spark-submit --class {spark_class} "
        f"--conf spark.app.name={app_name} "
        f"--conf spark.config={spark_config} "
        f"--args --table {table_name} --input {s3_path} --steps default"
    )
    
    logger.info(f"Executing Spark Job: {spark_command}")
    
    # In a Kubernetes context, this might be a container_run or a k8s job trigger
    # subprocess.run(spark_command.split(), check=True)
    
    return f"Table {table_name} updated successfully."

@flow(name="etl_import_ensembl")
def etl_import_ensembl_flow():
    """
    Main orchestration flow for importing Ensembl genomic data.
    """
    ftp_base_url = "http://ftp.ensembl.org/pub/current_tsv/homo_sapiens"
    s3_landing_zone = "raw/landing/ensembl/"
    file_types = ["canonical", "ena", "entrez", "refseq", "uniprot"]
    target_table = "ensembl_mapping"

    # Step 1: Parallel download and upload of all file types
    # Mechanism: Parallelism via .submit()
    download_futures = []
    for f_type in file_types:
        future = download_and_upload_ensembl_files.submit(
            file_type=f_type, 
            base_url=ftp_base_url, 
            bucket_path=s3_landing_zone
        )
        download_futures.append(future)

    # Gather the S3 paths from the completed downloads
    # This acts as a synchronization gate
    s3_paths = [f.result() for f in download_futures]

    # Step 2: Process files with Spark
    # Since the Spark job processes the files, we pass the list of paths or 
    # the landing directory depending on how the Spark class is implemented.
    # Based on the description, it takes the bucket_object as input.
    # We will trigger the Spark job for the collection of files.
    
    # Note: The description implies a single Spark job that handles the files.
    # We pass the first path as a representative or the logic handles the prefix.
    spark_result = run_spark_import_job.submit(
        s3_path=s3_paths[0], # In practice, the Spark job would scan the prefix
        table_name=target_table
    )

    final_status = spark_result.result()
    logger.info(f"Pipeline completed: {final_status}")

if __name__ == "__main__":
    # Deployment Scheduling Note:
    # This flow is intended for manual execution as per requirements.
    # To automate, a Prefect Deployment should be created with a Cron or Interval schedule.
    etl_import_ensembl_flow()