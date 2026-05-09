import os
import requests
import hashlib
import subprocess
from typing import List, Dict, Any, Tuple
from dagster import (
    op,
    job,
    In,
    Out,
    AssetMaterialization,
    MetadataValue,
    OpExecutionContext,
    configurable,
    StringSource,
    IntSource,
)

# Define configuration for the job
@configurable
class EnsemblConfig:
    ftp_base_url: str = "http://ftp.ensembl.org/pub/current_tsv/homo_sapiens"
    s3_bucket: str = "cqgc-dev-app-datalake"
    s3_prefix: str = "raw/landing/ensembl"
    spark_class: str = "bio.ferlab.datalake.spark3.publictables.ImportPublicTable"
    spark_config: str = "config-etl-large"
    table_name: str = "ensembl_mapping"
    app_name: str = "etl_import_ensembl_table"
    file_types: List[str] = ["canonical", "ena", "entrez", "refseq", "uniprot"]


@op(
    out=Out(
        dict,
        description="Dictionary mapping file types to their S3 paths",
    ),
    required_resource_keys={"s3"},
)
def download_ensembl_files(context: OpExecutionContext, config: EnsemblConfig) -> Dict[str, str]:
    """Download Ensembl mapping files from FTP, check checksums, and upload to object storage."""
    
    # Download checksums file first
    checksums_url = f"{config.ftp_base_url}/CHECKSUMS"
    context.log.info(f"Downloading checksums from {checksums_url}")
    
    try:
        checksums_response = requests.get(checksums_url)
        checksums_response.raise_for_status()
        checksums_content = checksums_response.text
    except requests.RequestException as e:
        context.log.error(f"Failed to download checksums: {e}")
        raise
    
    # Parse checksums
    checksums = {}
    for line in checksums_content.split('\n'):
        if line.strip():
            parts = line.split()
            if len(parts) >= 2:
                checksums[parts[1]] = parts[0]
    
    downloaded_files = {}
    
    # Download each file type
    for file_type in config.file_types:
        filename = f"Homo_sapiens.GRCh38.{file_type}.tsv.gz"
        file_url = f"{config.ftp_base_url}/{filename}"
        s3_path = f"{config.s3_prefix}/{filename}"
        
        context.log.info(f"Processing {file_type} file: {filename}")
        
        # Download file
        try:
            file_response = requests.get(file_url, stream=True)
            file_response.raise_for_status()
            
            # Calculate MD5 checksum
            md5_hash = hashlib.md5()
            file_content = file_response.content
            md5_hash.update(file_content)
            calculated_checksum = md5_hash.hexdigest()
            
            # Verify checksum
            expected_checksum = checksums.get(filename)
            if expected_checksum and calculated_checksum != expected_checksum:
                context.log.error(
                    f"Checksum mismatch for {filename}: "
                    f"expected {expected_checksum}, got {calculated_checksum}"
                )
                raise ValueError(f"Checksum verification failed for {filename}")
            
            # Upload to S3 (using AWS CLI as a simple approach)
            temp_file = f"/tmp/{filename}"
            with open(temp_file, 'wb') as f:
                f.write(file_content)
            
            s3_uri = f"s3://{config.s3_bucket}/{s3_path}"
            upload_cmd = ["aws", "s3", "cp", temp_file, s3_uri]
            
            context.log.info(f"Uploading {filename} to {s3_uri}")
            result = subprocess.run(upload_cmd, capture_output=True, text=True)
            
            if result.returncode != 0:
                context.log.error(f"S3 upload failed: {result.stderr}")
                raise RuntimeError(f"Failed to upload {filename} to S3")
            
            # Clean up temp file
            os.remove(temp_file)
            
            downloaded_files[file_type] = s3_path
            
            # Log asset materialization
            context.log_event(
                AssetMaterialization(
                    asset_key=s3_path,
                    description=f"Ensembl {file_type} mapping file",
                    metadata={
                        "file_size": len(file_content),
                        "checksum": calculated_checksum,
                        "s3_uri": s3_uri,
                    },
                )
            )
            
        except requests.RequestException as e:
            context.log.error(f"Failed to download {filename}: {e}")
            raise
        except Exception as e:
            context.log.error(f"Failed to process {filename}: {e}")
            raise
    
    context.log.info(f"Successfully downloaded and uploaded {len(downloaded_files)} files")
    return downloaded_files


@op(
    ins={"downloaded_files": In(dict)},
    required_resource_keys={"spark"},
)
def process_with_spark(
    context: OpExecutionContext, 
    downloaded_files: Dict[str, str],
    config: EnsemblConfig
) -> str:
    """Process Ensembl mapping files with Spark and load into structured table."""
    
    context.log.info("Starting Spark job to process Ensembl mapping files")
    
    # Prepare input paths for Spark
    input_paths = []
    for file_type, s3_path in downloaded_files.items():
        s3_uri = f"s3://{config.s3_bucket}/{s3_path}"
        input_paths.append(s3_uri)
    
    # Build Spark submit command
    spark_submit_cmd = [
        "spark-submit",
        "--class", config.spark_class,
        "--master", "k8s://https://kubernetes.default.svc",
        "--conf", f"spark.app.name={config.app_name}",
        "--conf", f"spark.kubernetes.namespace=default",
        "--conf", f"spark.kubernetes.container.image=ferlab/spark:3.3.0",
        "--conf", f"spark.kubernetes.driver.request.cores=2",
        "--conf", f"spark.kubernetes.driver.memory=8g",
        "--conf", f"spark.kubernetes.executor.request.cores=2",
        "--conf", f"spark.kubernetes.executor.memory=8g",
        "--conf", f"spark.kubernetes.executor.instances=4",
    ]
    
    # Add custom Spark config
    if config.spark_config:
        spark_submit_cmd.extend(["--conf", f"spark.config={config.spark_config}"])
    
    # Add application arguments
    spark_submit_cmd.extend([
        "--input-paths", ",".join(input_paths),
        "--table-name", config.table_name,
        "--steps", "default",
    ])
    
    # Execute Spark job
    context.log.info(f"Executing Spark job: {' '.join(spark_submit_cmd)}")
    
    try:
        result = subprocess.run(spark_submit_cmd, capture_output=True, text=True, timeout=3600)
        
        if result.returncode != 0:
            context.log.error(f"Spark job failed: {result.stderr}")
            raise RuntimeError("Spark job execution failed")
        
        context.log.info("Spark job completed successfully")
        context.log.info(f"Spark output: {result.stdout}")
        
    except subprocess.TimeoutExpired:
        context.log.error("Spark job timed out after 1 hour")
        raise
    except Exception as e:
        context.log.error(f"Failed to execute Spark job: {e}")
        raise
    
    # Log table materialization
    context.log_event(
        AssetMaterialization(
            asset_key=config.table_name,
            description="Processed Ensembl mapping table",
            metadata={
                "input_files": len(input_paths),
                "spark_class": config.spark_class,
                "app_name": config.app_name,
            },
        )
    )
    
    return config.table_name


@job(
    resource_defs={
        "s3": None,  # Would be configured with actual S3 resource
        "spark": None,  # Would be configured with actual Spark resource
    },
)
def etl_import_ensembl():
    """ETL pipeline for importing Ensembl genomic data from FTP to object storage and processing with Spark."""
    
    config = EnsemblConfig()
    
    # Step 1: Download files from FTP and upload to S3
    downloaded_files = download_ensembl_files(config)
    
    # Step 2: Process files with Spark and load into table
    process_with_spark(downloaded_files, config)


if __name__ == "__main__":
    etl_import_ensembl.execute_in_process()