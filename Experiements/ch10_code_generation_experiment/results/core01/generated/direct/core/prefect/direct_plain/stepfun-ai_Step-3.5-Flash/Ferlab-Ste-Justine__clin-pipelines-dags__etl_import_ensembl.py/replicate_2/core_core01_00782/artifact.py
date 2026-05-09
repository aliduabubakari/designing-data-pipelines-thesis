import ftplib
import hashlib
import subprocess
import boto3
from prefect import flow, task
from typing import Dict, List

# Spark configuration presets
SPARK_CONFIGS = {
    "config-etl-large": {
        "spark.executor.memory": "4g",
        "spark.driver.memory": "4g",
        "spark.executor.cores": "2",
        "spark.executor.instances": "4",
        "spark.sql.adaptive.enabled": "true",
        "spark.sql.adaptive.coalescePartitions.enabled": "true",
    }
}

@task
def download_checksums(version: str, ftp_base_url: str) -> Dict[str, str]:
    """Download and parse CHECKSUMS file from Ensembl FTP."""
    parts = ftp_base_url.split('/')
    host = parts[0]
    path = '/'.join(parts[1:]) if len(parts) > 1 else ''
    
    ftp = ftplib.FTP(host)
    ftp.login()
    if path:
        ftp.cwd(path)
    
    checksum_lines = []
    ftp.retrlines('RETR CHECKSUMS', checksum_lines.append)
    ftp.quit()
    
    checksums = {}
    for line in checksum_lines:
        parts = line.strip().split()
        if len(parts) == 2:
            md5, filename = parts
            checksums[filename] = md5
    
    return checksums

@task
def download_and_upload_file(
    file_type: str, 
    version: str, 
    ftp_base_url: str, 
    checksums: Dict[str, str],
    s3_bucket: str, 
    s3_path: str
) -> str:
    """Download a single Ensembl mapping file, verify checksum, and upload to S3."""
    filename = f"Homo_sapiens.GRCh38.{version}.{file_type}.tsv.gz"
    s3_key = f"{s3_path}{filename}"
    s3_uri = f"s3://{s3_bucket}/{s3_key}"
    
    parts = ftp_base_url.split('/')
    host = parts[0]
    path = '/'.join(parts[1:]) if len(parts) > 1 else ''
    
    ftp = ftplib.FTP(host)
    ftp.login()
    if path:
        ftp.cwd(path)
    
    # Download file to memory for checksum verification
    import io
    file_buffer = io.BytesIO()
    ftp.retrbinary(f'RETR {filename}', file_buffer.write)
    file_buffer.seek(0)
    
    # Verify checksum
    file_md5 = hashlib.md5(file_buffer.read()).hexdigest()
    if filename not in checksums:
        raise ValueError(f"Checksum not found for {filename}")
    if file_md5 != checksums[filename]:
        raise ValueError(f"MD5 mismatch for {filename}: expected {checksums[filename]}, got {file_md5}")
    
    # Upload to S3
    file_buffer.seek(0)
    s3 = boto3.client('s3')
    s3.upload_fileobj(file_buffer, s3_bucket, s3_key)
    
    ftp.quit()
    return s3_uri

@task
def run_spark_job(
    version: str,
    types: List[str],
    s3_base_uri: str,
    spark_class: str,
    spark_config: Dict[str, str],
    table_name: str,
    app_name: str,
    jar_path: str
) -> None:
    """Execute Spark job to process Ensembl mapping files."""
    command = ["spark-submit"]
    command += ["--class", spark_class]
    
    # Add spark configuration
    for key, value in spark_config.items():
        command += ["--conf", f"{key}={value}"]
    
    # Set application name if not already in config
    if 'spark.app.name' not in spark_config:
        command += ["--conf", f"spark.app.name={app_name}"]
    
    # Add job parameters
    command += ["--conf", f"input.path={s3_base_uri}"]
    command += ["--conf", f"version={version}"]
    command += ["--conf", f"types={','.join(types)}"]
    command += ["--conf", f"table.name={table_name}"]
    
    command += [jar_path]
    
    subprocess.run(command, check=True)

@flow(name="etl_import_ensembl")
def etl_import_ensembl(
    version: str,
    ftp_base_url: str = "ftp.ensembl.org/pub/current_tsv/homo_sapiens",
    s3_bucket: str = "cqgc-dev-app-datalake",
    s3_path: str = "raw/landing/ensembl/",
    spark_config_name: str = "config-etl-large",
    table_name: str = "ensembl_mapping",
    app_name: str = "etl_import_ensembl_table",
    jar_path: str = "/opt/spark/jars/datalake.jar"
) -> None:
    """
    ETL pipeline for importing Ensembl genomic data from FTP to object storage and processing with Spark.
    
    Args:
        version: Ensembl version (e.g., "108")
        ftp_base_url: Base URL for Ensembl FTP
        s3_bucket: S3 bucket name
        s3_path: S3 path for raw Ensembl files
        spark_config_name: Name of Spark configuration preset
        table_name: Target table name
        app_name: Spark application name
        jar_path: Path to Spark job JAR file
    """
    file_types = ["canonical", "ena", "entrez", "refseq", "uniprot"]
    
    # Step 1: Download and verify checksums
    checksums = download_checksums(version, ftp_base_url)
    
    # Step 2: Download and upload all mapping files in parallel
    s3_uris = []
    for file_type in file_types:
        s3_uri = download_and_upload_file.submit(
            file_type, version, ftp_base_url, checksums, s3_bucket, s3_path
        )
        s3_uris.append(s3_uri)
    
    # Wait for all uploads to complete
    for future in s3_uris:
        future.result()
    
    # Step 3: Process files with Spark
    s3_base_uri = f"s3://{s3_bucket}/{s3_path}"
    spark_config = SPARK_CONFIGS[spark_config_name]
    
    run_spark_job(
        version=version,
        types=file_types,
        s3_base_uri=s3_base_uri,
        spark_class="bio.ferlab.datalake.spark3.publictables.ImportPublicTable",
        spark_config=spark_config,
        table_name=table_name,
        app_name=app_name,
        jar_path=jar_path
    )

if __name__ == '__main__':
    # Manual execution - for deployment scheduling, use Prefect deployments
    etl_import_ensembl(version="108")