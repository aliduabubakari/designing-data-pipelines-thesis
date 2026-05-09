import os
import hashlib
import tempfile
from typing import List, Dict, Any
import requests
import boto3
from botocore.exceptions import ClientError
from dagster import (
    op,
    job,
    Out,
    Output,
    OpExecutionContext,
    get_dagster_logger,
    resource,
    Field,
    StringSource,
)
from pyspark.sql import SparkSession

# Resource definitions
@resource(
    config_schema={
        "ftp_base_url": Field(StringSource, default_value="http://ftp.ensembl.org/pub/current_tsv/homo_sapiens"),
        "s3_endpoint": Field(StringSource, default_value=""),
        "s3_access_key": Field(StringSource, default_value=""),
        "s3_secret_key": Field(StringSource, default_value=""),
        "s3_bucket": Field(StringSource, default_value="cqgc-dev-app-datalake"),
        "spark_master": Field(StringSource, default_value="local[*]"),
    }
)
def etl_resources(context):
    """Resource providing connections to FTP, S3, and Spark."""
    return {
        "ftp_base_url": context.resource_config["ftp_base_url"],
        "s3_client": boto3.client(
            "s3",
            endpoint_url=context.resource_config["s3_endpoint"] or None,
            aws_access_key_id=context.resource_config["s3_access_key"],
            aws_secret_access_key=context.resource_config["s3_secret_key"],
        ),
        "s3_bucket": context.resource_config["s3_bucket"],
        "spark_master": context.resource_config["spark_master"],
    }

# Helper functions
def compute_md5(file_path: str) -> str:
    """Compute MD5 checksum of a file."""
    hash_md5 = hashlib.md5()
    with open(file_path, "rb") as f:
        for chunk in iter(lambda: f.read(4096), b""):
            hash_md5.update(chunk)
    return hash_md5.hexdigest()

def download_file(url: str, local_path: str) -> bool:
    """Download a file from URL to local path."""
    try:
        response = requests.get(url, stream=True, timeout=30)
        response.raise_for_status()
        with open(local_path, "wb") as f:
            for chunk in response.iter_content(chunk_size=8192):
                f.write(chunk)
        return True
    except Exception as e:
        get_dagster_logger().error(f"Failed to download {url}: {e}")
        return False

def upload_to_s3(s3_client, local_path: str, bucket: str, s3_key: str) -> bool:
    """Upload a file to S3."""
    try:
        s3_client.upload_file(local_path, bucket, s3_key)
        return True
    except ClientError as e:
        get_dagster_logger().error(f"Failed to upload to S3 {s3_key}: {e}")
        return False

# Ops
@op(
    required_resource_keys={"etl_resources"},
    out={
        "canonical_file": Out(str),
        "ena_file": Out(str),
        "entrez_file": Out(str),
        "refseq_file": Out(str),
        "uniprot_file": Out(str),
    },
)
def download_and_upload_ensembl_files(context: OpExecutionContext):
    """Download Ensembl mapping files from FTP and upload to S3."""
    resources = context.resources.etl_resources
    ftp_base_url = resources["ftp_base_url"]
    s3_client = resources["s3_client"]
    s3_bucket = resources["s3_bucket"]
    logger = get_dagster_logger()
    
    file_types = ["canonical", "ena", "entrez", "refseq", "uniprot"]
    downloaded_files = {}
    
    # Download checksums file
    checksums_url = f"{ftp_base_url}/CHECKSUMS"
    with tempfile.NamedTemporaryFile(mode="w+b", delete=False) as tmp_checksum:
        checksum_path = tmp_checksum.name
    if not download_file(checksums_url, checksum_path):
        raise Exception("Failed to download CHECKSUMS file")
    
    # Read checksums to get version
    version = None
    with open(checksum_path, "r") as f:
        for line in f:
            if "Homo_sapiens.GRCh38" in line and ".canonical.tsv.gz" in line:
                # Extract version from filename pattern
                parts = line.split()
                filename = parts[-1]
                version_part = filename.split(".")[2]
                if version_part.startswith("v"):
                    version = version_part
                    break
    
    if not version:
        version = "v110"  # fallback version
    
    logger.info(f"Detected Ensembl version: {version}")
    
    # Process each file type
    for file_type in file_types:
        filename = f"Homo_sapiens.GRCh38.{version}.{file_type}.tsv.gz"
        file_url = f"{ftp_base_url}/{filename}"
        
        with tempfile.NamedTemporaryFile(mode="w+b", delete=False, suffix=".tsv.gz") as tmp_file:
            local_path = tmp_file.name
        
        logger.info(f"Downloading {filename} from {file_url}")
        if not download_file(file_url, local_path):
            raise Exception(f"Failed to download {filename}")
        
        # Verify file size
        file_size = os.path.getsize(local_path)
        if file_size == 0:
            raise Exception(f"Downloaded file {filename} is empty")
        
        logger.info(f"Downloaded {filename} ({file_size} bytes)")
        
        # Upload to S3
        s3_key = f"raw/landing/ensembl/{filename}"
        logger.info(f"Uploading {filename} to s3://{s3_bucket}/{s3_key}")
        if not upload_to_s3(s3_client, local_path, s3_bucket, s3_key):
            raise Exception(f"Failed to upload {filename} to S3")
        
        downloaded_files[file_type] = s3_key
        
        # Clean up local file
        os.unlink(local_path)
    
    # Clean up checksum file
    os.unlink(checksum_path)
    
    # Yield outputs
    yield Output(downloaded_files["canonical"], "canonical_file")
    yield Output(downloaded_files["ena"], "ena_file")
    yield Output(downloaded_files["entrez"], "entrez_file")
    yield Output(downloaded_files["refseq"], "refseq_file")
    yield Output(downloaded_files["uniprot"], "uniprot_file")

@op(
    required_resource_keys={"etl_resources"},
)
def process_with_spark(
    context: OpExecutionContext,
    canonical_file: str,
    ena_file: str,
    entrez_file: str,
    refseq_file: str,
    uniprot_file: str,
) -> str:
    """Process Ensembl mapping files with Spark and load into structured table."""
    resources = context.resources.etl_resources
    s3_bucket = resources["s3_bucket"]
    spark_master = resources["spark_master"]
    logger = get_dagster_logger()
    
    logger.info("Starting Spark processing")
    
    # Initialize Spark session
    spark = SparkSession.builder \
        .appName("etl_import_ensembl_table") \
        .master(spark_master) \
        .config("spark.sql.warehouse.dir", "/tmp/spark-warehouse") \
        .config("spark.hadoop.fs.s3a.access.key", os.getenv("AWS_ACCESS_KEY_ID", "")) \
        .config("spark.hadoop.fs.s3a.secret.key", os.getenv("AWS_SECRET_ACCESS_KEY", "")) \
        .config("spark.hadoop.fs.s3a.endpoint", os.getenv("AWS_ENDPOINT_URL", "")) \
        .config("spark.hadoop.fs.s3a.path.style.access", "true") \
        .getOrCreate()
    
    try:
        # Read all files
        file_paths = {
            "canonical": f"s3a://{s3_bucket}/{canonical_file}",
            "ena": f"s3a://{s3_bucket}/{ena_file}",
            "entrez": f"s3a://{s3_bucket}/{entrez_file}",
            "refseq": f"s3a://{s3_bucket}/{refseq_file}",
            "uniprot": f"s3a://{s3_bucket}/{uniprot_file}",
        }
        
        dataframes = {}
        for file_type, path in file_paths.items():
            logger.info(f"Reading {file_type} from {path}")
            df = spark.read.csv(path, sep="\t", header=True, inferSchema=True)
            dataframes[file_type] = df
            logger.info(f"{file_type} schema: {df.schema}")
            logger.info(f"{file_type} count: {df.count()}")
        
        # Here you would implement the actual merging/processing logic
        # For now, we'll just union all dataframes as a placeholder
        combined_df = None
        for file_type, df in dataframes.items():
            # Add source column
            df_with_source = df.withColumn("source_type", spark.sql.functions.lit(file_type))
            if combined_df is None:
                combined_df = df_with_source
            else:
                combined_df = combined_df.unionByName(df_with_source, allowMissingColumns=True)
        
        if combined_df:
            # Create or replace table
            table_name = "ensembl_mapping"
            logger.info(f"Writing to table {table_name}")
            combined_df.write \
                .mode("overwrite") \
                .saveAsTable(table_name)
            
            final_count = combined_df.count()
            logger.info(f"Final table {table_name} has {final_count} rows")
        else:
            logger.warning("No data to process")
        
        spark.stop()
        return f"Successfully processed Ensembl data into ensembl_mapping table"
        
    except Exception as e:
        spark.stop()
        logger.error(f"Spark processing failed: {e}")
        raise

# Job definition
@job(resource_defs={"etl_resources": etl_resources})
def etl_import_ensembl():
    """ETL pipeline for importing Ensembl genomic data from FTP to object storage and processing with Spark."""
    # Step 1: Download and upload files
    files_output = download_and_upload_ensembl_files()
    
    # Step 2: Process with Spark (depends on all files being available)
    process_with_spark(
        canonical_file=files_output.canonical_file,
        ena_file=files_output.ena_file,
        entrez_file=files_output.entrez_file,
        refseq_file=files_output.refseq_file,
        uniprot_file=files_output.uniprot_file,
    )

if __name__ == "__main__":
    # Local execution
    result = etl_import_ensembl.execute_in_process(
        run_config={
            "resources": {
                "etl_resources": {
                    "config": {
                        "ftp_base_url": "http://ftp.ensembl.org/pub/current_tsv/homo_sapiens",
                        "s3_endpoint": "",
                        "s3_access_key": "",
                        "s3_secret_key": "",
                        "s3_bucket": "cqgc-dev-app-datalake",
                        "spark_master": "local[*]",
                    }
                }
            }
        }
    )
    print(f"Job completed: {result.success}")