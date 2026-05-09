import os
import requests
import boto3
import subprocess
from prefect import flow, task

# Configuration - would typically come from environment or Prefect blocks
ENSEMBL_FTP_URL = "http://ftp.ensembl.org/pub/current_tsv/homo_sapiens"
S3_BUCKET = os.getenv("S3_BUCKET", "cqgc-dev-app-datalake")  # Example bucket name
S3_PREFIX = "raw/landing/ensembl"
SPARK_JAR = os.getenv("SPARK_JAR", "/opt/spark/jars/datalake.jar")  # Example jar path
SPARK_SUBMIT = os.getenv("SPARK_SUBMIT", "spark-submit")


@task
def get_current_version(url: str) -> str:
    """Extract current Ensembl version from CHECKSUMS file."""
    checksum_url = f"{url}/CHECKSUMS"
    response = requests.get(checksum_url, timeout=30)
    response.raise_for_status()
    
    # Parse CHECKSUMS to find version from first matching file
    # Expected pattern: Homo_sapiens.GRCh38.{version}.{type}.tsv.gz
    for line in response.text.splitlines():
        if "Homo_sapiens.GRCh38" in line and ".tsv.gz" in line:
            parts = line.split()
            if len(parts) >= 2:
                filename = parts[1]
                # Extract version between GRCh38. and next dot
                try:
                    version = filename.split("GRCh38.")[1].split(".")[0]
                    return version
                except IndexError:
                    continue
    
    raise ValueError("Could not determine Ensembl version from CHECKSUMS")


@task
def download_and_upload_file(url: str, version: str, file_type: str, bucket: str, prefix: str) -> str:
    """Download specific Ensembl mapping file and upload to S3."""
    filename = f"Homo_sapiens.GRCh38.{version}.{file_type}.tsv.gz"
    file_url = f"{url}/{filename}"
    
    # Download file
    response = requests.get(file_url, stream=True, timeout=60)
    response.raise_for_status()
    
    # Upload to S3
    s3_client = boto3.client('s3')
    s3_key = f"{prefix}/{filename}"
    s3_client.upload_fileobj(response.raw, bucket, s3_key)
    
    return f"s3://{bucket}/{s3_key}"


@task
def run_spark_job(bucket: str, prefix: str, types: list, spark_class: str, 
                 spark_config: str, table_name: str, steps: str, app_name: str) -> None:
    """Submit Spark job to process Ensembl mapping files."""
    # Construct input path pattern (all types for current version)
    # Note: We need to extract version from one of the uploaded files
    # For simplicity, we'll list objects to get version from first file
    s3_client = boto3.client('s3')
    list_response = s3_client.list_objects_v2(
        Bucket=bucket,
        Prefix=f"{prefix}/Homo_sapiens.GRCh38."
    )
    
    version = None
    if 'Contents' in list_response and len(list_response['Contents']) > 0:
        first_key = list_response['Contents'][0]['Key']
        try:
            version = first_key.split("GRCh38.")[1].split(".")[0]
        except IndexError:
            raise ValueError(f"Could not parse version from S3 key: {first_key}")
    
    if not version:
        raise ValueError("No Ensembl files found in S3")
    
    # Build input paths for all types
    input_paths = [f"s3://{bucket}/{prefix}/Homo_sapiens.GRCh38.{version}.{t}.tsv.gz" 
                   for t in types]
    input_path = ",".join(input_paths)
    
    # Build spark-submit command
    cmd = [
        SPARK_SUBMIT,
        "--class", spark_class,
        "--conf", f"spark.config={spark_config}",
        "--conf", f"spark.app.name={app_name}",
        SPARK_JAR,
        "--input", input_path,
        "--output", f"s3://{bucket}/processed/ensembl_mapping",
        "--table_name", table_name,
        "--steps", steps
    ]
    
    # Execute spark-submit
    result = subprocess.run(cmd, capture_output=True, text=True, check=False)
    
    if result.returncode != 0:
        raise RuntimeError(f"Spark job failed: {result.stderr}")
    
    print(f"Spark job completed: {result.stdout}")


@flow(name="etl_import_ensembl")
def etl_import_ensembl_flow():
    """Main ETL flow for importing Ensembl genomic data."""
    # Step 1: Download and upload Ensembl mapping files
    version = get_current_version(ENSEMBL_FTP_URL)
    
    file_types = ["canonical", "ena", "entrez", "refseq", "uniprot"]
    
    # Parallel download and upload for all file types
    futures = [
        download_and_upload_file.submit(
            url=ENSEMBL_FTP_URL,
            version=version,
            file_type=ft,
            bucket=S3_BUCKET,
            prefix=S3_PREFIX
        ) for ft in file_types
    ]
    
    # Wait for all uploads to complete
    uploaded_files = [f.result() for f in futures]
    print(f"Uploaded {len(uploaded_files)} files to S3")
    
    # Step 2: Process files with Spark
    run_spark_job(
        bucket=S3_BUCKET,
        prefix=S3_PREFIX,
        types=file_types,
        spark_class="bio.ferlab.datalake.spark3.publictables.ImportPublicTable",
        spark_config="config-etl-large",
        table_name="ensembl_mapping",
        steps="default",
        app_name="etl_import_ensembl_table"
    )


if __name__ == '__main__':
    # Local execution
    etl_import_ensembl_flow()
    
# Deployment note: For production scheduling, deploy this flow with:
# - Schedule: manual (as per pipeline description)
# - Could add cron schedule if needed, e.g., for weekly Ensembl updates
# - Consider adding parameters for environment (dev/staging/prod)