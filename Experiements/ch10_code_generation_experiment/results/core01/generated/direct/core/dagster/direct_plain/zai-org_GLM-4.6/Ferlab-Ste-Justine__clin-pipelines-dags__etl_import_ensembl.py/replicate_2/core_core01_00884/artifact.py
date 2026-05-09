import os
import subprocess
import requests
import hashlib
from typing import List, Tuple
from dagster import op, job, Out, In, configured


@op
def download_and_upload_ensembl_files(context) -> List[str]:
    """Download Ensembl mapping files from FTP, check checksums, and upload to object storage."""
    base_url = "http://ftp.ensembl.org/pub/current_tsv/homo_sapiens"
    file_types = ["canonical", "ena", "entrez", "refseq", "uniprot"]
    downloaded_files = []
    
    # Download checksums file
    checksums_url = f"{base_url}/CHECKSUMS"
    checksums_response = requests.get(checksums_url)
    checksums_response.raise_for_status()
    checksums_content = checksums_response.text
    
    # Parse checksums
    checksums = {}
    for line in checksums_content.split('\n'):
        if line.strip():
            parts = line.split()
            if len(parts) >= 2:
                checksums[parts[1]] = parts[0]
    
    # Download each file type
    for file_type in file_types:
        filename = f"Homo_sapiens.GRCh38.{file_type}.tsv.gz"
        file_url = f"{base_url}/{filename}"
        
        context.log.info(f"Downloading {filename} from {file_url}")
        
        # Download file
        response = requests.get(file_url, stream=True)
        response.raise_for_status()
        
        # Save to temporary location
        temp_path = f"/tmp/{filename}"
        with open(temp_path, 'wb') as f:
            for chunk in response.iter_content(chunk_size=8192):
                f.write(chunk)
        
        # Verify checksum
        with open(temp_path, 'rb') as f:
            file_hash = hashlib.md5(f.read()).hexdigest()
        
        expected_checksum = checksums.get(filename)
        if expected_checksum and file_hash != expected_checksum:
            raise ValueError(f"Checksum mismatch for {filename}: expected {expected_checksum}, got {file_hash}")
        
        # Upload to S3 (using aws s3 cp command as placeholder)
        s3_path = f"s3://cqgc-prod-app-datalake/raw/landing/ensembl/{filename}"
        context.log.info(f"Uploading {filename} to {s3_path}")
        
        upload_cmd = ["aws", "s3", "cp", temp_path, s3_path]
        result = subprocess.run(upload_cmd, capture_output=True, text=True)
        if result.returncode != 0:
            raise RuntimeError(f"Failed to upload {filename} to S3: {result.stderr}")
        
        downloaded_files.append(s3_path)
        
        # Clean up temporary file
        os.remove(temp_path)
    
    context.log.info(f"Successfully downloaded and uploaded {len(downloaded_files)} files")
    return downloaded_files


@op
def process_ensembl_with_spark(context, s3_files: List[str]) -> str:
    """Process Ensembl mapping files with Spark and load into structured table."""
    context.log.info("Starting Spark job to process Ensembl mapping files")
    
    # Prepare Spark submit command
    spark_submit_cmd = [
        "spark-submit",
        "--class", "bio.ferlab.datalake.spark3.publictables.ImportPublicTable",
        "--master", "k8s://https://kubernetes.default.svc",
        "--conf", "spark.kubernetes.namespace=etl",
        "--conf", "spark.kubernetes.container.image=ferlab/spark:latest",
        "--conf", "spark.kubernetes.driver.request.cores=2",
        "--conf", "spark.kubernetes.driver.memory=8g",
        "--conf", "spark.kubernetes.executor.request.cores=2",
        "--conf", "spark.kubernetes.executor.memory=8g",
        "--conf", "spark.kubernetes.executor.instances=4",
        "--conf", "spark.app.name=etl_import_ensembl_table",
        "--conf", "spark.sql.shuffle.partitions=200",
        "--conf", "spark.hadoop.fs.s3a.aws.credentials.provider=com.amazonaws.auth.DefaultAWSCredentialsProviderChain",
        "--files", ",".join(s3_files),
        "--conf", "spark.app.args=--table_name=ensembl_mapping --steps=default",
        "spark-etl.jar"
    ]
    
    context.log.info(f"Executing Spark job with command: {' '.join(spark_submit_cmd)}")
    
    # Execute Spark job
    result = subprocess.run(spark_submit_cmd, capture_output=True, text=True)
    
    if result.returncode != 0:
        context.log.error(f"Spark job failed: {result.stderr}")
        raise RuntimeError(f"Spark job failed with exit code {result.returncode}")
    
    context.log.info("Spark job completed successfully")
    context.log.info(f"Spark stdout: {result.stdout}")
    
    return "ensembl_mapping"


@job
def etl_import_ensembl_job():
    """ETL pipeline for importing Ensembl genomic data from FTP to object storage and processing with Spark."""
    s3_files = download_and_upload_ensembl_files()
    process_ensembl_with_spark(s3_files)


if __name__ == "__main__":
    etl_import_ensembl_job.execute_in_process()