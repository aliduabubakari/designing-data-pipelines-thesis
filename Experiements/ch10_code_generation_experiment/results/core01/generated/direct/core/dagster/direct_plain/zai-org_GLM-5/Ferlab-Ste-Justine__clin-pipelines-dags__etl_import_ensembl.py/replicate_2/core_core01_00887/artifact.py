"""
Dagster pipeline for ETL import of Ensembl genomic data.
Pipeline ID: Ferlab-Ste-Justine__clin-pipelines-dags__etl_import_ensembl.py
"""

from dagster import op, job, Out, In, OpExecutionContext, Config, resource
from typing import Dict, List, Optional
import subprocess
import os
import urllib.request
import hashlib
import re
from datetime import datetime


# Configuration
class EnsemblETLConfig(Config):
    """Configuration for Ensembl ETL pipeline."""
    ensembl_ftp_base: str = "http://ftp.ensembl.org/pub/current_tsv/homo_sapiens"
    s3_bucket: str = "cqgc-prod-app-datalake"
    s3_prefix: str = "raw/landing/ensembl/"
    local_temp_dir: str = "/tmp/ensembl_download"
    mapping_types: List[str] = ["canonical", "ena", "entrez", "refseq", "uniprot"]
    spark_class: str = "bio.ferlab.datalake.spark3.publictables.ImportPublicTable"
    spark_config: str = "config-etl-large"
    table_name: str = "ensembl_mapping"
    app_name: str = "etl_import_ensembl_table"


@resource(description="S3-compatible storage resource")
def s3_resource(context):
    """Resource for S3-compatible object storage operations."""
    class S3Client:
        def __init__(self):
            self.bucket = "cqgc-prod-app-datalake"
        
        def upload_file(self, local_path: str, s3_key: str) -> bool:
            """Upload a file to S3 using awscli."""
            s3_uri = f"s3://{self.bucket}/{s3_key}"
            result = subprocess.run(
                ["aws", "s3", "cp", local_path, s3_uri],
                capture_output=True,
                text=True
            )
            return result.returncode == 0
    
    return S3Client()


@op(
    out={
        "downloaded_files": Out(
            Dict[str, str],
            description="Dictionary mapping file types to local file paths"
        ),
        "s3_paths": Out(
            Dict[str, str],
            description="Dictionary mapping file types to S3 paths"
        ),
        "version": Out(
            str,
            description="Extracted Ensembl version"
        ),
    }
)
def download_ensembl_files(
    context: OpExecutionContext,
    config: EnsemblETLConfig
) -> tuple:
    """
    Download Ensembl mapping files from FTP, verify checksums,
    and prepare paths for S3 upload.
    
    Downloads files for each mapping type: canonical, ena, entrez, refseq, uniprot.
    """
    os.makedirs(config.local_temp_dir, exist_ok=True)
    
    downloaded_files: Dict[str, str] = {}
    s3_paths: Dict[str, str] = {}
    version: Optional[str] = None
    
    # Download the CHECKSUMS file first
    checksums_url = f"{config.ensembl_ftp_base}/CHECKSUMS"
    checksums_path = os.path.join(config.local_temp_dir, "CHECKSUMS")
    
    context.log.info(f"Downloading checksums from {checksums_url}")
    try:
        urllib.request.urlretrieve(checksums_url, checksums_path)
    except Exception as e:
        context.log.warning(f"Could not download checksums file: {e}")
    
    # Parse checksums file
    checksums: Dict[str, str] = {}
    if os.path.exists(checksums_path):
        with open(checksums_path, 'r') as f:
            for line in f:
                match = re.match(r'(\w+)\s+(\S+)', line.strip())
                if match:
                    checksums[match.group(2)] = match.group(1)
    
    # Download each mapping file type
    for mapping_type in config.mapping_types:
        # Find matching file in checksums or construct expected filename
        matching_file = None
        expected_md5 = None
        
        for filename, md5 in checksums.items():
            if mapping_type in filename and filename.endswith('.tsv.gz'):
                matching_file = filename
                expected_md5 = md5
                break
        
        if not matching_file:
            # Construct expected filename pattern if not found in checksums
            # Use a default version pattern
            matching_file = f"Homo_sapiens.GRCh38.110.{mapping_type}.tsv.gz"
        
        # Extract version from filename
        version_match = re.search(r'GRCh38\.(\d+)', matching_file)
        if version_match:
            version = version_match.group(1)
        
        download_url = f"{config.ensembl_ftp_base}/{matching_file}"
        local_path = os.path.join(config.local_temp_dir, matching_file)
        
        context.log.info(f"Downloading {matching_file} from {download_url}")
        
        try:
            urllib.request.urlretrieve(download_url, local_path)
            
            # Verify MD5 checksum if available
            if expected_md5:
                with open(local_path, 'rb') as f:
                    file_hash = hashlib.md5(f.read()).hexdigest()
                
                if file_hash == expected_md5:
                    context.log.info(f"Checksum verified for {matching_file}")
                else:
                    context.log.warning(
                        f"Checksum mismatch for {matching_file}: "
                        f"expected {expected_md5}, got {file_hash}"
                    )
            
            downloaded_files[mapping_type] = local_path
            s3_paths[mapping_type] = f"{config.s3_prefix}{matching_file}"
            
        except Exception as e:
            context.log.error(f"Failed to download {matching_file}: {e}")
            raise
    
    # Use default version if not extracted
    if not version:
        version = "110"
        context.log.info(f"Using default version: {version}")
    
    return downloaded_files, s3_paths, version


@op(
    ins={
        "download_result": In(tuple, description="Download result from previous step")
    },
    out=Out(
        Dict[str, str],
        description="Upload results with S3 URIs and version"
    )
)
def upload_to_object_storage(
    context: OpExecutionContext,
    config: EnsemblETLConfig,
    download_result: tuple
) -> Dict[str, str]:
    """
    Upload downloaded Ensembl files to S3-compatible object storage.
    
    Uses awscli subprocess command for S3 upload operations.
    """
    downloaded_files, s3_paths, version = download_result
    upload_results: Dict[str, str] = {"version": version}
    
    for mapping_type, local_path in downloaded_files.items():
        s3_key = s3_paths[mapping_type]
        s3_uri = f"s3://{config.s3_bucket}/{s3_key}"
        
        context.log.info(f"Uploading {local_path} to {s3_uri}")
        
        # Execute S3 upload using subprocess (shell_command mechanism)
        result = subprocess.run(
            ["aws", "s3", "cp", local_path, s3_uri],
            capture_output=True,
            text=True
        )
        
        if result.returncode == 0:
            context.log.info(f"Successfully uploaded {mapping_type} to {s3_uri}")
            upload_results[mapping_type] = s3_uri
        else:
            context.log.error(f"Failed to upload {mapping_type}: {result.stderr}")
            raise Exception(f"S3 upload failed for {mapping_type}: {result.stderr}")
    
    return upload_results


@op(
    ins={
        "upload_results": In(
            Dict[str, str],
            description="Upload results with S3 URIs"
        )
    },
    out=Out(str, description="Table processing status")
)
def process_ensembl_table(
    context: OpExecutionContext,
    config: EnsemblETLConfig,
    upload_results: Dict[str, str]
) -> str:
    """
    Process Ensembl mapping files with Spark and load into structured table.
    
    Executes spark-submit with the ImportPublicTable class to process
    the uploaded files and create the ensembl_mapping table.
    """
    version = upload_results.get("version", "unknown")
    
    context.log.info(
        f"Starting Spark job {config.app_name} for table {config.table_name}"
    )
    
    # Construct input path for Spark job
    input_path = f"s3://{config.s3_bucket}/{config.s3_prefix}"
    
    # Construct spark-submit command
    spark_cmd = [
        "spark-submit",
        "--class", config.spark_class,
        "--master", "local[*]",
        "--conf", f"spark.app.name={config.app_name}",
        "--conf", "spark.sql.catalogImplementation=hive",
        "/opt/spark/jars/datalake-spark3.jar",
        "--table-name", config.table_name,
        "--input-path", input_path,
        "--version", version,
        "--steps", "default",
    ]
    
    context.log.info(f"Executing spark-submit command")
    
    # Execute Spark job (shell_command mechanism via subprocess)
    result = subprocess.run(
        spark_cmd,
        capture_output=True,
        text=True
    )
    
    if result.returncode == 0:
        context.log.info(
            f"Spark job completed successfully for table {config.table_name}"
        )
        return "success"
    else:
        context.log.error(f"Spark job failed: {result.stderr}")
        raise Exception(f"Spark job failed with error: {result.stderr}")


@job(
    config=EnsemblETLConfig,
    description=(
        "ETL pipeline for importing Ensembl genomic data from FTP "
        "to object storage and processing with Spark. "
        "Downloads Ensembl mapping files, uploads to S3, "
        "and processes with Spark into structured tables."
    )
)
def etl_import_ensembl():
    """
    ETL pipeline for Ensembl data import.
    
    Pipeline flow:
    1. download_ensembl_files: Download mapping files from Ensembl FTP
    2. upload_to_object_storage: Upload files to S3-compatible storage
    3. process_ensembl_table: Process files with Spark into database table
    """
    download_result = download_ensembl_files()
    upload_results = upload_to_object_storage(download_result)
    process_ensembl_table(upload_results)


if __name__ == '__main__':
    # Local execution entry point
    result = etl_import_ensembl.execute_in_process()
    
    if result.success:
        print("Pipeline executed successfully")
    else:
        print("Pipeline execution failed")
        for event in result.all_events:
            if event.event_type_value == "STEP_FAILURE":
                print(f"Step failure: {event}")