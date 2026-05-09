import os
import hashlib
import tempfile
from typing import Dict, List, Optional
import requests
import boto3
from botocore.exceptions import ClientError
from dagster import (
    op,
    job,
    Out,
    Output,
    DynamicOut,
    DynamicOutput,
    get_dagster_logger,
    Field,
    String,
    Array,
    resource,
    Config,
)
from dagster_pyspark import pyspark_resource
from pyspark.sql import SparkSession

logger = get_dagster_logger()

# Configuration
class EnsemblConfig(Config):
    ftp_base_url: str = "http://ftp.ensembl.org/pub/current_tsv/homo_sapiens"
    file_types: List[str] = ["canonical", "ena", "entrez", "refseq", "uniprot"]
    bucket_name: str = "cqgc-dev-app-datalake"
    raw_prefix: str = "raw/landing/ensembl/"
    table_name: str = "ensembl_mapping"
    spark_config: str = "config-etl-large"
    spark_class: str = "bio.ferlab.datalake.spark3.publictables.ImportPublicTable"
    app_name: str = "etl_import_ensembl_table"

# Resources
@resource
def s3_resource():
    return boto3.client(
        's3',
        endpoint_url=os.getenv('S3_ENDPOINT', 'https://s3.amazonaws.com'),
        aws_access_key_id=os.getenv('AWS_ACCESS_KEY_ID', 'minioadmin'),
        aws_secret_access_key=os.getenv('AWS_SECRET_ACCESS_KEY', 'minioadmin')
    )

# Helper functions
def calculate_md5(file_path: str) -> str:
    hash_md5 = hashlib.md5()
    with open(file_path, "rb") as f:
        for chunk in iter(lambda: f.read(4096), b""):
            hash_md5.update(chunk)
    return hash_md5.hexdigest()

def download_checksums(url: str) -> Dict[str, str]:
    checksums_url = f"{url}/CHECKSUMS"
    response = requests.get(checksums_url)
    checksums = {}
    if response.status_code == 200:
        for line in response.text.splitlines():
            if line.strip():
                parts = line.split()
                if len(parts) >= 2:
                    checksums[parts[1]] = parts[0]
    return checksums

# Ops
@op(
    out=DynamicOut(),
    config_schema={
        "ftp_base_url": Field(String, default_value="http://ftp.ensembl.org/pub/current_tsv/homo_sapiens"),
        "file_types": Field(Array(String), default_value=["canonical", "ena", "entrez", "refseq", "uniprot"])
    }
)
def get_file_list(context) -> DynamicOutput:
    """Get list of Ensembl files to download."""
    config = context.op_config
    file_types = config["file_types"]
    
    for file_type in file_types:
        filename = f"Homo_sapiens.GRCh38.current.{file_type}.tsv.gz"
        yield DynamicOutput(
            {
                "file_type": file_type,
                "filename": filename,
                "url": f"{config['ftp_base_url']}/{filename}"
            },
            mapping_key=file_type
        )

@op(
    required_resource_keys={"s3"},
    config_schema={
        "bucket_name": Field(String, default_value="cqgc-dev-app-datalake"),
        "raw_prefix": Field(String, default_value="raw/landing/ensembl/")
    }
)
def download_and_upload_ensembl_file(context, file_info: Dict) -> Dict:
    """Download Ensembl file from FTP and upload to S3."""
    config = context.op_config
    s3_client = context.resources.s3
    bucket_name = config["bucket_name"]
    raw_prefix = config["raw_prefix"]
    
    url = file_info["url"]
    filename = file_info["filename"]
    file_type = file_info["file_type"]
    
    s3_key = f"{raw_prefix}{filename}"
    
    # Check if file already exists in S3
    try:
        s3_client.head_object(Bucket=bucket_name, Key=s3_key)
        logger.info(f"File {s3_key} already exists in S3, skipping download.")
        return {
            "file_type": file_type,
            "s3_key": s3_key,
            "downloaded": False
        }
    except ClientError:
        # File doesn't exist, proceed with download
        pass
    
    # Download file
    logger.info(f"Downloading {url}")
    response = requests.get(url, stream=True)
    response.raise_for_status()
    
    with tempfile.NamedTemporaryFile(delete=False, suffix=".tsv.gz") as tmp_file:
        for chunk in response.iter_content(chunk_size=8192):
            if chunk:
                tmp_file.write(chunk)
        tmp_file.flush()
        
        # Upload to S3
        logger.info(f"Uploading {filename} to s3://{bucket_name}/{s3_key}")
        s3_client.upload_file(tmp_file.name, bucket_name, s3_key)
        
        # Clean up temp file
        os.unlink(tmp_file.name)
    
    return {
        "file_type": file_type,
        "s3_key": s3_key,
        "downloaded": True
    }

@op(
    required_resource_keys={"spark"},
    config_schema={
        "spark_class": Field(String, default_value="bio.ferlab.datalake.spark3.publictables.ImportPublicTable"),
        "spark_config": Field(String, default_value="config-etl-large"),
        "table_name": Field(String, default_value="ensembl_mapping"),
        "app_name": Field(String, default_value="etl_import_ensembl_table"),
        "bucket_name": Field(String, default_value="cqgc-dev-app-datalake")
    }
)
def process_with_spark(context, file_results: List[Dict]) -> str:
    """Process Ensembl files with Spark."""
    config = context.op_config
    spark = context.resources.spark.spark_session
    
    # Filter for files that were actually downloaded
    downloaded_files = [result for result in file_results if result.get("downloaded", False)]
    
    if not downloaded_files:
        logger.info("No new files downloaded, skipping Spark processing.")
        return "skipped"
    
    # In a real implementation, this would call the actual Spark class
    # For now, we'll simulate processing by reading the files
    logger.info(f"Processing {len(downloaded_files)} files with Spark")
    
    for file_result in downloaded_files:
        s3_key = file_result["s3_key"]
        file_type = file_result["file_type"]
        
        s3_path = f"s3a://{config['bucket_name']}/{s3_key}"
        logger.info(f"Processing {s3_path} for file type {file_type}")
        
        # Read the gzipped TSV file
        df = spark.read.csv(
            s3_path,
            sep="\t",
            header=True,
            inferSchema=True,
            compression="gzip"
        )
        
        logger.info(f"Schema for {file_type}: {df.schema}")
        logger.info(f"Row count for {file_type}: {df.count()}")
        
        # In a real implementation, you would transform and write to the target table
        # df.write.mode("append").saveAsTable(config["table_name"])
    
    logger.info(f"Spark processing completed for table: {config['table_name']}")
    return "completed"

@op
def collect_results(file_results: List[Dict]) -> List[Dict]:
    """Collect results from parallel file downloads."""
    return file_results

# Job definition
@job(
    resource_defs={
        "s3": s3_resource,
        "spark": pyspark_resource
    },
    config={
        "ops": {
            "get_file_list": {
                "config": {
                    "ftp_base_url": "http://ftp.ensembl.org/pub/current_tsv/homo_sapiens",
                    "file_types": ["canonical", "ena", "entrez", "refseq", "uniprot"]
                }
            },
            "download_and_upload_ensembl_file": {
                "config": {
                    "bucket_name": "cqgc-dev-app-datalake",
                    "raw_prefix": "raw/landing/ensembl/"
                }
            },
            "process_with_spark": {
                "config": {
                    "spark_class": "bio.ferlab.datalake.spark3.publictables.ImportPublicTable",
                    "spark_config": "config-etl-large",
                    "table_name": "ensembl_mapping",
                    "app_name": "etl_import_ensembl_table",
                    "bucket_name": "cqgc-dev-app-datalake"
                }
            }
        }
    }
)
def etl_import_ensembl():
    """ETL pipeline for importing Ensembl genomic data."""
    # Get list of files to process
    file_infos = get_file_list()
    
    # Process each file in parallel
    file_results = file_infos.map(download_and_upload_ensembl_file)
    
    # Collect results
    collected_results = collect_results(file_results.collect())
    
    # Process with Spark
    process_with_spark(collected_results)

if __name__ == "__main__":
    result = etl_import_ensembl.execute_in_process()
    print(f"Job completed with result: {result.success}")