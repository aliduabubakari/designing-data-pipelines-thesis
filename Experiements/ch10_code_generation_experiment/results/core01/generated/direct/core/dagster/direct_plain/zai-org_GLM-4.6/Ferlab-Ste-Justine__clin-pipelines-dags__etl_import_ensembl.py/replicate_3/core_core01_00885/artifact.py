import os
import subprocess
from typing import List, Tuple

import requests
from dagster import (
    AssetMaterialization,
    In,
    JobDefinition,
    MetadataValue,
    OpDefinition,
    Out,
    op,
    job,
)


@op(
    out={
        "canonical_file": Out(str),
        "ena_file": Out(str),
        "entrez_file": Out(str),
        "refseq_file": Out(str),
        "uniprot_file": Out(str),
        "s3_paths": Out(List[str]),
    }
)
def download_ensembl_files(context) -> Tuple[str, str, str, str, str, List[str]]:
    """Download Ensembl mapping files from FTP, check for new versions, and upload to object storage."""
    
    base_url = "http://ftp.ensembl.org/pub/current_tsv/homo_sapiens"
    checksums_url = f"{base_url}/CHECKSUMS"
    
    # Get current version from checksums
    try:
        response = requests.get(checksums_url)
        response.raise_for_status()
        checksums_content = response.text
        
        # Extract version from checksums (assuming it's in the filename)
        lines = checksums_content.split('\n')
        version = "current"  # Default fallback
        for line in lines:
            if 'Homo_sapiens.GRCh38.' in line and '.tsv.gz' in line:
                # Extract version from filename pattern
                parts = line.split()
                if len(parts) > 1:
                    filename = parts[1]
                    if 'GRCh38.' in filename:
                        version_part = filename.split('GRCh38.')[1].split('.')[0]
                        if version_part.isdigit():
                            version = version_part
                        break
    except Exception as e:
        context.log.warning(f"Failed to get version from checksums: {e}")
        version = "current"
    
    # File types to download
    file_types = ["canonical", "ena", "entrez", "refseq", "uniprot"]
    downloaded_files = []
    s3_paths = []
    
    # Download each file type
    for file_type in file_types:
        filename = f"Homo_sapiens.GRCh38.{version}.{file_type}.tsv.gz"
        file_url = f"{base_url}/{filename}"
        local_path = f"/tmp/{filename}"
        
        try:
            # Download file
            response = requests.get(file_url, stream=True)
            response.raise_for_status()
            
            with open(local_path, 'wb') as f:
                for chunk in response.iter_content(chunk_size=8192):
                    f.write(chunk)
            
            downloaded_files.append(local_path)
            context.log.info(f"Downloaded {filename} to {local_path}")
            
            # Upload to S3 (using AWS CLI as example)
            s3_path = f"s3://cqgc-prod-app-datalake/raw/landing/ensembl/{filename}"
            try:
                subprocess.run(
                    ["aws", "s3", "cp", local_path, s3_path],
                    check=True,
                    capture_output=True,
                    text=True
                )
                s3_paths.append(s3_path)
                context.log.info(f"Uploaded {filename} to {s3_path}")
                
                # Record asset materialization
                context.log_event(
                    AssetMaterialization(
                        asset_key=f"ensembl_raw_{file_type}",
                        description=f"Ensembl {file_type} mapping file",
                        metadata={
                            "file_path": local_path,
                            "s3_path": s3_path,
                            "size": MetadataValue.int(os.path.getsize(local_path)),
                        },
                    )
                )
            except subprocess.CalledProcessError as e:
                context.log.error(f"Failed to upload {filename} to S3: {e}")
                raise
                
        except Exception as e:
            context.log.error(f"Failed to download {filename}: {e}")
            raise
    
    # Return individual file paths and S3 paths
    return (
        downloaded_files[0] if len(downloaded_files) > 0 else "",
        downloaded_files[1] if len(downloaded_files) > 1 else "",
        downloaded_files[2] if len(downloaded_files) > 2 else "",
        downloaded_files[3] if len(downloaded_files) > 3 else "",
        downloaded_files[4] if len(downloaded_files) > 4 else "",
        s3_paths,
    )


@op(
    ins={
        "s3_paths": In(List[str]),
    }
)
def process_ensembl_with_spark(context, s3_paths: List[str]) -> str:
    """Process Ensembl mapping files with Spark and load into structured table."""
    
    # Spark job configuration
    spark_class = "bio.ferlab.datalake.spark3.publictables.ImportPublicTable"
    spark_config = "config-etl-large"
    table_name = "ensembl_mapping"
    app_name = "etl_import_ensembl_table"
    
    # Build spark-submit command
    spark_submit_cmd = [
        "spark-submit",
        "--class", spark_class,
        "--master", "k8s://https://kubernetes.default.svc",
        "--conf", f"spark.app.name={app_name}",
        "--conf", f"spark.config={spark_config}",
        "--conf", f"spark.table.name={table_name}",
    ]
    
    # Add S3 paths as arguments
    for s3_path in s3_paths:
        spark_submit_cmd.extend(["--conf", f"spark.input.path={s3_path}"])
    
    # Add JAR file (assuming it's available)
    spark_submit_cmd.append("/opt/spark/jars/etl-import-ensembl.jar")
    
    try:
        # Execute Spark job
        result = subprocess.run(
            spark_submit_cmd,
            check=True,
            capture_output=True,
            text=True,
            timeout=3600  # 1 hour timeout
        )
        
        context.log.info(f"Spark job completed successfully: {result.stdout}")
        
        # Record asset materialization for the table
        context.log_event(
            AssetMaterialization(
                asset_key="ensembl_mapping",
                description="Processed Ensembl mapping table",
                metadata={
                    "table_name": table_name,
                    "spark_class": spark_class,
                    "input_files": MetadataValue.json(s3_paths),
                },
            )
        )
        
        return table_name
        
    except subprocess.TimeoutExpired:
        context.log.error("Spark job timed out after 1 hour")
        raise
    except subprocess.CalledProcessError as e:
        context.log.error(f"Spark job failed: {e.stderr}")
        raise
    except Exception as e:
        context.log.error(f"Unexpected error running Spark job: {e}")
        raise


@job
def etl_import_ensembl():
    """ETL pipeline for importing Ensembl genomic data from FTP to object storage and processing with Spark."""
    
    # Download files and get S3 paths
    download_results = download_ensembl_files()
    
    # Process with Spark
    process_ensembl_with_spark(download_results["s3_paths"])


if __name__ == "__main__":
    etl_import_ensembl.execute_in_process()