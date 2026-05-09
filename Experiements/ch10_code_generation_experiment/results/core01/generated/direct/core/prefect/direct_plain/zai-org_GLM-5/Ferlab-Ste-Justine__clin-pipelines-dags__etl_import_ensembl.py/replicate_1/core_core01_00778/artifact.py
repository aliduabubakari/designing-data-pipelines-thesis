"""
ETL Pipeline for importing Ensembl genomic data from FTP to object storage
and processing with Spark.

Pipeline ID: Ferlab-Ste-Justine__clin-pipelines-dags__etl_import_ensembl.py
"""

from prefect import flow, task
from typing import List, Dict, Optional
import os
import subprocess
import hashlib
import time
from datetime import datetime


@task(retries=3, retry_delay_seconds=60)
def download_checksums(base_url: str, download_dir: str) -> Dict[str, str]:
    """
    Download and parse MD5 checksums file from Ensembl FTP.
    """
    import requests
    
    checksums_url = f"{base_url}/CHECKSUMS"
    checksums_path = os.path.join(download_dir, "CHECKSUMS")
    
    os.makedirs(download_dir, exist_ok=True)
    
    response = requests.get(checksums_url, timeout=300)
    response.raise_for_status()
    
    with open(checksums_path, 'w') as f:
        f.write(response.text)
    
    checksums = {}
    for line in response.text.strip().split('\n'):
        parts = line.strip().split()
        if len(parts) >= 2:
            md5_hash = parts[0]
            filename = parts[-1]
            checksums[filename] = md5_hash
    
    return checksums


@task(retries=3, retry_delay_seconds=60)
def download_ensembl_file(
    file_type: str,
    version: str,
    base_url: str,
    download_dir: str,
    checksums: Dict[str, str]
) -> str:
    """
    Download a specific Ensembl mapping file and verify its checksum.
    """
    import requests
    
    filename = f"Homo_sapiens.GRCh38.{version}.{file_type}.tsv.gz"
    url = f"{base_url}/{filename}"
    file_path = os.path.join(download_dir, filename)
    
    os.makedirs(download_dir, exist_ok=True)
    
    response = requests.get(url, timeout=600, stream=True)
    response.raise_for_status()
    
    with open(file_path, 'wb') as f:
        for chunk in response.iter_content(chunk_size=8192):
            f.write(chunk)
    
    if filename in checksums:
        expected_md5 = checksums[filename]
        with open(file_path, 'rb') as f:
            file_hash = hashlib.md5(f.read()).hexdigest()
        
        if file_hash != expected_md5:
            os.remove(file_path)
            raise ValueError(
                f"Checksum mismatch for {filename}. "
                f"Expected: {expected_md5}, Got: {file_hash}"
            )
    
    return file_path


@task(retries=3, retry_delay_seconds=30)
def upload_to_s3(
    file_path: str,
    bucket_name: str,
    s3_key: str,
    endpoint_url: Optional[str] = None
) -> str:
    """
    Upload file to S3-compatible object storage using aws cli.
    """
    full_s3_path = f"s3://{bucket_name}/{s3_key}"
    
    cmd = ["aws", "s3", "cp", file_path, full_s3_path]
    
    if endpoint_url:
        cmd.extend(["--endpoint-url", endpoint_url])
    
    result = subprocess.run(cmd, capture_output=True, text=True)
    
    if result.returncode != 0:
        raise RuntimeError(f"Failed to upload to S3: {result.stderr}")
    
    return full_s3_path


@task(retries=2, retry_delay_seconds=120)
def run_spark_job(
    input_paths: List[str],
    table_name: str,
    spark_class: str,
    spark_config: str,
    app_name: str,
    bucket_name: str
) -> bool:
    """
    Execute Spark job to process Ensembl mapping files and load into table.
    Uses spark-submit with Kubernetes support.
    """
    input_paths_str = ",".join(input_paths)
    
    spark_submit_cmd = [
        "spark-submit",
        "--class", spark_class,
        "--master", "k8s://https://kubernetes.default.svc",
        "--deploy-mode", "cluster",
        "--name", app_name,
        "--conf", f"spark.kubernetes.container.image=spark:latest",
        "--conf", f"spark.executor.instances=3",
        "--conf", f"spark.executor.memory=4g",
        "--conf", f"spark.driver.memory=2g",
        "--conf", f"spark.sql.catalogImplementation=hive",
        "/opt/spark/jars/datalake-etl.jar",
        "--input-paths", input_paths_str,
        "--table-name", table_name,
        "--bucket", bucket_name,
        "--config", spark_config
    ]
    
    result = subprocess.run(spark_submit_cmd, capture_output=True, text=True)
    
    if result.returncode != 0:
        raise RuntimeError(f"Spark job failed: {result.stderr}")
    
    return True


@task
def check_for_new_version(
    base_url: str,
    current_version: str
) -> Dict[str, bool]:
    """
    Check if there's a new version of Ensembl data available.
    """
    import requests
    
    version_url = f"{base_url}/../current_VERSION"
    
    try:
        response = requests.get(version_url, timeout=30)
        response.raise_for_status()
        latest_version = response.text.strip()
        
        is_new = latest_version != current_version
        
        return {
            "current_version": current_version,
            "latest_version": latest_version,
            "is_new_version": is_new
        }
    except requests.RequestException:
        return {
            "current_version": current_version,
            "latest_version": current_version,
            "is_new_version": False
        }


@task
def send_notification(
    message: str,
    notification_type: str = "log"
) -> bool:
    """
    Send notification about pipeline status.
    """
    if notification_type == "log":
        print(f"[NOTIFICATION] {message}")
    elif notification_type == "email":
        pass
    
    return True


@flow(name="etl_import_ensembl")
def etl_import_ensembl(
    ensembl_version: str = "110",
    base_url: str = "http://ftp.ensembl.org/pub/current_tsv/homo_sapiens",
    bucket_name: str = "cqgc-dev-app-datalake",
    download_dir: str = "/tmp/ensembl_download",
    file_types: List[str] = None,
    spark_class: str = "bio.ferlab.datalake.spark3.publictables.ImportPublicTable",
    spark_config: str = "config-etl-large",
    table_name: str = "ensembl_mapping",
    app_name: str = "etl_import_ensembl_table",
    s3_endpoint: Optional[str] = None
) -> Dict[str, str]:
    """
    ETL pipeline for importing Ensembl genomic data from FTP to object storage
    and processing with Spark.
    
    Steps:
    1. Download Ensembl mapping files from FTP, check for new versions
    2. Upload to object storage
    3. Process with Spark and load into structured table
    """
    if file_types is None:
        file_types = ["canonical", "ena", "entrez", "refseq", "uniprot"]
    
    version_check = check_for_new_version(base_url, ensembl_version)
    
    if version_check["is_new_version"]:
        send_notification(
            f"New Ensembl version available: {version_check['latest_version']}. "
            f"Current: {version_check['current_version']}"
        )
    
    checksums = download_checksums(base_url, download_dir)
    
    download_futures = []
    for file_type in file_types:
        future = download_ensembl_file.submit(
            file_type=file_type,
            version=ensembl_version,
            base_url=base_url,
            download_dir=download_dir,
            checksums=checksums
        )
        download_futures.append((file_type, future))
    
    downloaded_files = {}
    for file_type, future in download_futures:
        downloaded_files[file_type] = future.result()
    
    upload_futures = []
    for file_type, file_path in downloaded_files.items():
        s3_key = f"raw/landing/ensembl/Homo_sapiens.GRCh38.{ensembl_version}.{file_type}.tsv.gz"
        future = upload_to_s3.submit(
            file_path=file_path,
            bucket_name=bucket_name,
            s3_key=s3_key,
            endpoint_url=s3_endpoint
        )
        upload_futures.append((file_type, future))
    
    uploaded_paths = []
    for file_type, future in upload_futures:
        s3_path = future.result()
        uploaded_paths.append(s3_path)
    
    spark_success = run_spark_job(
        input_paths=uploaded_paths,
        table_name=table_name,
        spark_class=spark_class,
        spark_config=spark_config,
        app_name=app_name,
        bucket_name=bucket_name
    )
    
    if spark_success:
        send_notification(
            f"Ensembl ETL pipeline completed successfully. "
            f"Version: {ensembl_version}, Files processed: {len(uploaded_paths)}"
        )
    
    return {
        "status": "completed",
        "version": ensembl_version,
        "files_processed": str(len(uploaded_paths)),
        "table_name": table_name,
        "spark_job_status": "success" if spark_success else "failed"
    }


if __name__ == '__main__':
    result = etl_import_ensembl()
    print(f"Pipeline result: {result}")


# Deployment scheduling (manual trigger):
# To create a deployment with manual trigger:
# prefect deployment build etl_import_ensembl.py:etl_import_ensembl \
#   --name etl-import-ensembl-deployment \
#   --apply
# 
# To run manually:
# prefect deployment run etl-import-ensembl/etl-import-ensembl-deployment
#
# For scheduled execution, add --cron or --interval flags:
# prefect deployment build etl_import_ensembl.py:etl_import_ensembl \
#   --name etl-import-ensembl-scheduled \
#   --cron "0 2 * * 0" \
#   --apply