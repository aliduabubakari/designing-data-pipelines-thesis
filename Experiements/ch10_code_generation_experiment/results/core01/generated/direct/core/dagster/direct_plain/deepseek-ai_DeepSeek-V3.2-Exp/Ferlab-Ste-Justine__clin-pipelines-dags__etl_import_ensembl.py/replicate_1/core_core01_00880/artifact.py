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
    In,
    Nothing,
    OpExecutionContext,
    get_dagster_logger,
    resource,
    Config,
)
from pyspark.sql import SparkSession
from pyspark.sql.types import StructType, StructField, StringType, IntegerType
import subprocess
import time

# Configuration classes
class EnsemblConfig(Config):
    ftp_base_url: str = "http://ftp.ensembl.org/pub/current_tsv/homo_sapiens"
    file_types: List[str] = ["canonical", "ena", "entrez", "refseq", "uniprot"]
    bucket_name: str = "cqgc-dev-app-datalake"
    raw_prefix: str = "raw/landing/ensembl/"
    spark_config: str = "config-etl-large"
    table_name: str = "ensembl_mapping"

# Resource definitions
@resource
def s3_resource():
    return boto3.client(
        's3',
        endpoint_url=os.getenv('S3_ENDPOINT', 'https://s3.amazonaws.com'),
        aws_access_key_id=os.getenv('AWS_ACCESS_KEY_ID', 'minioadmin'),
        aws_secret_access_key=os.getenv('AWS_SECRET_ACCESS_KEY', 'minioadmin')
    )

@resource
def spark_resource(context: OpExecutionContext):
    return SparkSession.builder \
        .appName("etl_import_ensembl") \
        .config("spark.master", "local[*]") \
        .config("spark.sql.warehouse.dir", "/tmp/spark-warehouse") \
        .getOrCreate()

# Helper functions
def calculate_md5(file_path: str) -> str:
    hash_md5 = hashlib.md5()
    with open(file_path, "rb") as f:
        for chunk in iter(lambda: f.read(4096), b""):
            hash_md5.update(chunk)
    return hash_md5.hexdigest()

def download_file(url: str, local_path: str) -> bool:
    try:
        response = requests.get(url, stream=True, timeout=30)
        response.raise_for_status()
        with open(local_path, 'wb') as f:
            for chunk in response.iter_content(chunk_size=8192):
                f.write(chunk)
        return True
    except Exception as e:
        get_dagster_logger().error(f"Failed to download {url}: {e}")
        return False

def upload_to_s3(s3_client, local_path: str, bucket: str, key: str) -> bool:
    try:
        s3_client.upload_file(local_path, bucket, key)
        get_dagster_logger().info(f"Uploaded {local_path} to s3://{bucket}/{key}")
        return True
    except ClientError as e:
        get_dagster_logger().error(f"Failed to upload to S3: {e}")
        return False

# Operations
@op(
    required_resource_keys={"s3"},
    out={"downloaded_files": Out(dagster_type=Dict[str, str])}
)
def download_ensembl_files(context: OpExecutionContext, config: EnsemblConfig) -> Dict[str, str]:
    """Download Ensembl mapping files from FTP and upload to S3."""
    logger = get_dagster_logger()
    s3_client = context.resources.s3
    
    downloaded_files = {}
    
    # Download checksums file
    checksum_url = f"{config.ftp_base_url}/CHECKSUMS"
    with tempfile.NamedTemporaryFile(delete=False, suffix='.md5') as tmp_checksum:
        checksum_path = tmp_checksum.name
    
    if not download_file(checksum_url, checksum_path):
        raise Exception("Failed to download checksums file")
    
    # Read checksums
    checksums = {}
    with open(checksum_path, 'r') as f:
        for line in f:
            if line.strip():
                parts = line.strip().split()
                if len(parts) >= 2:
                    checksums[parts[1]] = parts[0]
    
    os.unlink(checksum_path)
    
    # Download and process each file type
    for file_type in config.file_types:
        filename = f"Homo_sapiens.GRCh38.{file_type}.tsv.gz"
        file_url = f"{config.ftp_base_url}/{filename}"
        
        with tempfile.NamedTemporaryFile(delete=False, suffix='.tsv.gz') as tmp_file:
            local_path = tmp_file.name
        
        logger.info(f"Downloading {filename} from {file_url}")
        
        if not download_file(file_url, local_path):
            os.unlink(local_path)
            raise Exception(f"Failed to download {filename}")
        
        # Verify checksum if available
        if filename in checksums:
            calculated_md5 = calculate_md5(local_path)
            expected_md5 = checksums[filename]
            if calculated_md5 != expected_md5:
                os.unlink(local_path)
                raise Exception(f"Checksum mismatch for {filename}")
        
        # Upload to S3
        s3_key = f"{config.raw_prefix}{filename}"
        if not upload_to_s3(s3_client, local_path, config.bucket_name, s3_key):
            os.unlink(local_path)
            raise Exception(f"Failed to upload {filename} to S3")
        
        downloaded_files[file_type] = s3_key
        os.unlink(local_path)
        logger.info(f"Successfully processed {filename}")
    
    return downloaded_files

@op(
    required_resource_keys={"spark"},
    ins={"downloaded_files": In(dagster_type=Dict[str, str])}
)
def process_with_spark(context: OpExecutionContext, config: EnsemblConfig, downloaded_files: Dict[str, str]):
    """Process Ensembl mapping files with Spark and load into structured table."""
    logger = get_dagster_logger()
    spark = context.resources.spark
    
    logger.info(f"Starting Spark processing with config: {config.spark_config}")
    logger.info(f"Processing files: {downloaded_files}")
    
    # Read and process each file type
    dfs = []
    for file_type, s3_path in downloaded_files.items():
        s3_url = f"s3a://{config.bucket_name}/{s3_path}"
        logger.info(f"Reading {file_type} from {s3_url}")
        
        # Read gzipped TSV file
        df = spark.read \
            .option("header", "true") \
            .option("delimiter", "\t") \
            .option("compression", "gzip") \
            .csv(s3_url)
        
        # Add file type as column
        df = df.withColumn("source_type", spark.sql.functions.lit(file_type))
        dfs.append(df)
    
    # Union all dataframes
    if dfs:
        combined_df = dfs[0]
        for df in dfs[1:]:
            combined_df = combined_df.union(df)
        
        # Create or replace table
        combined_df.write \
            .mode("overwrite") \
            .option("path", f"/tmp/{config.table_name}") \
            .saveAsTable(config.table_name)
        
        logger.info(f"Successfully created table {config.table_name} with {combined_df.count()} rows")
        
        # Show sample data
        spark.sql(f"SELECT * FROM {config.table_name} LIMIT 5").show()
    else:
        logger.warning("No dataframes to process")
    
    logger.info("Spark processing completed")

@job(
    resource_defs={
        "s3": s3_resource,
        "spark": spark_resource
    }
)
def etl_import_ensembl():
    """Main ETL pipeline for importing Ensembl genomic data."""
    config = EnsemblConfig()
    files = download_ensembl_files(config)
    process_with_spark(config, files)

if __name__ == "__main__":
    # Set environment variables for local execution
    os.environ['AWS_ACCESS_KEY_ID'] = os.getenv('AWS_ACCESS_KEY_ID', 'minioadmin')
    os.environ['AWS_SECRET_ACCESS_KEY'] = os.getenv('AWS_SECRET_ACCESS_KEY', 'minioadmin')
    os.environ['S3_ENDPOINT'] = os.getenv('S3_ENDPOINT', 'http://localhost:9000')
    
    result = etl_import_ensembl.execute_in_process()
    print(f"Job completed: {result.success}")