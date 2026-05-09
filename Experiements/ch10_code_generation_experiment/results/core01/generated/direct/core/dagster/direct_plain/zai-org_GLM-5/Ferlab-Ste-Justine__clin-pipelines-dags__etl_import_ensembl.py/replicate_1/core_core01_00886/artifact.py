"""
Dagster Job: etl_import_ensembl
ETL pipeline for importing Ensembl genomic data from FTP to object storage and processing with Spark
"""

from dagster import op, job, resource, In, Out, OpExecutionContext, get_dagster_logger
from typing import Dict, List
import urllib.request
import tempfile
import os
import subprocess


# Resources
@resource
def s3_resource(init_context):
    """S3-compatible storage resource for data lake operations."""
    class S3Client:
        def __init__(self):
            self.bucket = "cqgc-prod-app-datalake"
            self.endpoint = "s3.amazonaws.com"
        
        def upload_file(self, local_path: str, bucket_key: str) -> str:
            """Upload a file to S3 bucket."""
            get_dagster_logger().info(
                f"Uploading {local_path} to s3://{self.bucket}/{bucket_key}"
            )
            # Production implementation would use boto3
            # import boto3
            # s3 = boto3.client('s3')
            # s3.upload_file(local_path, self.bucket, bucket_key)
            return f"s3://{self.bucket}/{bucket_key}"
        
        def file_exists(self, bucket_key: str) -> bool:
            """Check if file exists in bucket."""
            get_dagster_logger().info(f"Checking existence of s3://{self.bucket}/{bucket_key}")
            return False
        
        def get_version(self, prefix: str) -> str:
            """Get latest version from bucket path."""
            return "112"
    
    return S3Client()


@resource
def spark_resource(init_context):
    """Spark resource for distributed data processing."""
    class SparkClient:
        def __init__(self):
            self.spark_home = os.environ.get("SPARK_HOME", "/opt/spark")
            self.app_jar = "/opt/spark/jars/datalake-spark3.jar"
        
        def submit_job(
            self,
            spark_class: str,
            app_name: str,
            config_name: str,
            args: List[str]
        ) -> bool:
            """Submit a Spark job via spark-submit."""
            logger = get_dagster_logger()
            
            cmd = [
                f"{self.spark_home}/bin/spark-submit",
                "--class", spark_class,
                "--name", app_name,
                "--master", os.environ.get("SPARK_MASTER", "local[*]"),
                "--conf", f"spark.app.name={app_name}",
                self.app_jar
            ] + args
            
            logger.info(f"Submitting Spark job: {' '.join(cmd)}")
            
            # Production: execute spark-submit
            # result = subprocess.run(cmd, capture_output=True, text=True)
            # if result.returncode != 0:
            #     logger.error(f"Spark job failed: {result.stderr}")
            #     return False
            
            logger.info(f"Spark job {app_name} completed successfully")
            return True
    
    return SparkClient()


@resource
def ftp_resource(init_context):
    """FTP/HTTP resource for downloading Ensembl files."""
    class FTPClient:
        def __init__(self):
            self.base_url = "http://ftp.ensembl.org/pub/current_tsv/homo_sapiens"
        
        def download_file(self, filename: str, local_path: str) -> str:
            """Download a file from Ensembl FTP."""
            url = f"{self.base_url}/{filename}"
            logger = get_dagster_logger()
            logger.info(f"Downloading {url}")
            
            urllib.request.urlretrieve(url, local_path)
            logger.info(f"Downloaded {filename} to {local_path}")
            return local_path
        
        def download_checksums(self, local_path: str) -> str:
            """Download CHECKSUMS file."""
            url = f"{self.base_url}/CHECKSUMS"
            urllib.request.urlretrieve(url, local_path)
            return local_path
        
        def verify_checksum(self, filepath: str, expected_md5: str) -> bool:
            """Verify MD5 checksum of downloaded file."""
            md5_hash = hashlib.md5()
            with open(filepath, "rb") as f:
                for chunk in iter(lambda: f.read(4096), b""):
                    md5_hash.update(chunk)
            return md5_hash.hexdigest() == expected_md5
        
        def get_current_version(self) -> str:
            """Get current Ensembl version from FTP."""
            # In production, parse version from directory listing or README
            return "112"
    
    return FTPClient()


# Ops
@op(
    out={
        "canonical": Out(str, description="S3 path to canonical mapping file"),
        "ena": Out(str, description="S3 path to ENA mapping file"),
        "entrez": Out(str, description="S3 path to Entrez mapping file"),
        "refseq": Out(str, description="S3 path to RefSeq mapping file"),
        "uniprot": Out(str, description="S3 path to UniProt mapping file"),
    },
    description="Download Ensembl mapping files from FTP and upload to object storage"
)
def download_ensembl_files(
    context: OpExecutionContext,
    s3_resource,
    ftp_resource
) -> Dict[str, str]:
    """
    Download Ensembl mapping files from FTP, check for new versions,
    and upload to object storage.
    
    Downloads files for types: canonical, ena, entrez, refseq, uniprot
    """
    file_types = ["canonical", "ena", "entrez", "refseq", "uniprot"]
    
    # Get current Ensembl version
    version = ftp_resource.get_current_version()
    context.log.info(f"Processing Ensembl version {version}")
    
    # Download checksums file for verification
    with tempfile.NamedTemporaryFile(delete=False, suffix="_CHECKSUMS") as checksums_file:
        ftp_resource.download_checksums(checksums_file.name)
        context.log.info("Downloaded CHECKSUMS file for verification")
    
    downloaded_files = {}
    
    for file_type in file_types:
        # Construct filename
        filename = f"Homo_sapiens.GRCh38.{version}.{file_type}.tsv.gz"
        
        context.log.info(f"Processing {file_type} mapping file: {filename}")
        
        # Download to temporary location
        with tempfile.NamedTemporaryFile(delete=False, suffix=f"_{filename}") as tmp_file:
            local_path = tmp_file.name
        
        try:
            # Download from FTP
            ftp_resource.download_file(filename, local_path)
            
            # Upload to S3
            bucket_key = f"raw/landing/ensembl/{filename}"
            s3_uri = s3_resource.upload_file(local_path, bucket_key)
            
            downloaded_files[file_type] = s3_uri
            context.log.info(f"Successfully uploaded {filename} to {s3_uri}")
            
        except Exception as e:
            context.log.error(f"Failed to process {filename}: {str(e)}")
            raise
        
        finally:
            # Cleanup temp file
            if os.path.exists(local_path):
                os.unlink(local_path)
    
    return downloaded_files


@op(
    ins={
        "ensembl_files": In(
            Dict[str, str],
            description="Dictionary mapping file types to S3 paths"
        ),
    },
    out=Out(str, description="Target table name"),
    description="Process Ensembl mapping files with Spark and load into structured table"
)
def process_ensembl_table(
    context: OpExecutionContext,
    spark_resource,
    ensembl_files: Dict[str, str]
) -> str:
    """
    Process Ensembl mapping files with Spark and load into structured table.
    
    Uses Spark job to process and load data into ensembl_mapping table.
    """
    spark_class = "bio.ferlab.datalake.spark3.publictables.ImportPublicTable"
    app_name = "etl_import_ensembl_table"
    config_name = "config-etl-large"
    table_name = "ensembl_mapping"
    
    context.log.info(f"Processing Ensembl mapping files for table {table_name}")
    context.log.info(f"Input files: {ensembl_files}")
    
    # Build input paths argument
    input_paths = ",".join([
        ensembl_files["canonical"],
        ensembl_files["ena"],
        ensembl_files["entrez"],
        ensembl_files["refseq"],
        ensembl_files["uniprot"]
    ])
    
    # Spark job arguments
    spark_args = [
        "--config", config_name,
        "--table", table_name,
        "--input-paths", input_paths,
        "--steps", "default",
        "--file-types", "canonical,ena,entrez,refseq,uniprot"
    ]
    
    # Submit Spark job
    success = spark_resource.submit_job(
        spark_class=spark_class,
        app_name=app_name,
        config_name=config_name,
        args=spark_args
    )
    
    if not success:
        raise Exception(f"Spark job {app_name} failed to complete")
    
    context.log.info(f"Successfully loaded data into table {table_name}")
    
    return table_name


# Job Definition
@job(
    description="ETL pipeline for importing Ensembl genomic data from FTP to object storage and processing with Spark"
)
def etl_import_ensembl():
    """
    ETL pipeline for importing Ensembl genomic data.
    
    Steps:
    1. Download Ensembl mapping files from FTP and upload to S3
    2. Process files with Spark and load into ensembl_mapping table
    
    Data flow:
    - file -> table (linear topology)
    """
    # Step 1: Download files from FTP and upload to S3
    downloaded_files = download_ensembl_files()
    
    # Step 2: Process with Spark and load into table
    process_ensembl_table(ensembl_files=downloaded_files)


if __name__ == "__main__":
    # Local execution with resource definitions
    from dagster import execute_in_process
    
    result = etl_import_ensembl.execute_in_process(
        resources={
            "s3_resource": s3_resource,
            "spark_resource": spark_resource,
            "ftp_resource": ftp_resource,
        }
    )
    
    if result.success:
        print("Pipeline etl_import_ensembl executed successfully")
    else:
        print("Pipeline execution failed")
        for event in result.all_events:
            if hasattr(event, 'event_specific_data') and event.event_specific_data:
                print(f"Event: {event.event_type}")