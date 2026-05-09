from prefect import flow, task
import subprocess
import requests
import os
from typing import List, Dict, Any
import hashlib
import boto3
from botocore.exceptions import NoCredentialsError

@task
def download_ensembl_files(
    base_url: str = "http://ftp.ensembl.org/pub/current_tsv/homo_sapiens",
    types: List[str] = ["canonical", "ena", "entrez", "refseq", "uniprot"]
) -> Dict[str, str]:
    """Download Ensembl mapping files from FTP and check for new versions."""
    downloaded_files = {}
    
    # First, download checksums file
    checksums_url = f"{base_url}/CHECKSUMS"
    try:
        checksums_response = requests.get(checksums_url)
        checksums_response.raise_for_status()
        checksums_content = checksums_response.text
        
        # Parse checksums
        checksums = {}
        for line in checksums_content.strip().split('\n'):
            if line.strip():
                parts = line.split()
                if len(parts) >= 2:
                    checksums[parts[1]] = parts[0]
        
        # Download each mapping file
        for file_type in types:
            filename = f"Homo_sapiens.GRCh38.{file_type}.tsv.gz"
            file_url = f"{base_url}/{filename}"
            
            try:
                file_response = requests.get(file_url)
                file_response.raise_for_status()
                
                # Save file locally
                local_path = f"/tmp/{filename}"
                with open(local_path, 'wb') as f:
                    f.write(file_response.content)
                
                # Verify checksum
                with open(local_path, 'rb') as f:
                    file_hash = hashlib.md5(f.read()).hexdigest()
                
                if filename in checksums and file_hash == checksums[filename]:
                    downloaded_files[file_type] = local_path
                    print(f"Successfully downloaded and verified {filename}")
                else:
                    print(f"Checksum mismatch for {filename}")
                    os.remove(local_path)
                    
            except requests.RequestException as e:
                print(f"Failed to download {filename}: {e}")
                
    except requests.RequestException as e:
        print(f"Failed to download checksums: {e}")
    
    return downloaded_files

@task
def upload_to_object_storage(
    downloaded_files: Dict[str, str],
    bucket_name: str = "cqgc-prod-app-datalake",
    bucket_prefix: str = "raw/landing/ensembl"
) -> Dict[str, str]:
    """Upload downloaded files to S3-compatible object storage."""
    uploaded_files = {}
    
    try:
        s3_client = boto3.client('s3')
        
        for file_type, local_path in downloaded_files.items():
            filename = os.path.basename(local_path)
            s3_key = f"{bucket_prefix}/{filename}"
            
            try:
                s3_client.upload_file(local_path, bucket_name, s3_key)
                uploaded_files[file_type] = f"s3://{bucket_name}/{s3_key}"
                print(f"Successfully uploaded {filename} to S3")
                
                # Clean up local file
                os.remove(local_path)
                
            except Exception as e:
                print(f"Failed to upload {filename}: {e}")
                
    except NoCredentialsError:
        print("S3 credentials not found")
    except Exception as e:
        print(f"Error initializing S3 client: {e}")
    
    return uploaded_files

@task
def run_spark_job(
    uploaded_files: Dict[str, str],
    spark_class: str = "bio.ferlab.datalake.spark3.publictables.ImportPublicTable",
    spark_config: str = "config-etl-large",
    table_name: str = "ensembl_mapping",
    steps: str = "default",
    app_name: str = "etl_import_ensembl_table"
) -> bool:
    """Run Spark job to process Ensembl mapping files."""
    try:
        # Prepare Spark job arguments
        spark_args = [
            "spark-submit",
            "--class", spark_class,
            "--master", "k8s://https://kubernetes.default.svc",
            "--conf", f"spark.app.name={app_name}",
            "--conf", f"spark.config={spark_config}",
            "--conf", f"spark.table.name={table_name}",
            "--conf", f"spark.steps={steps}",
        ]
        
        # Add file paths as arguments
        for file_type, s3_path in uploaded_files.items():
            spark_args.extend(["--conf", f"spark.input.{file_type}={s3_path}"])
        
        # Run Spark job
        result = subprocess.run(
            spark_args,
            capture_output=True,
            text=True,
            timeout=3600  # 1 hour timeout
        )
        
        if result.returncode == 0:
            print("Spark job completed successfully")
            return True
        else:
            print(f"Spark job failed: {result.stderr}")
            return False
            
    except subprocess.TimeoutExpired:
        print("Spark job timed out")
        return False
    except Exception as e:
        print(f"Error running Spark job: {e}")
        return False

@flow
def etl_import_ensembl():
    """ETL pipeline for importing Ensembl genomic data from FTP to object storage and processing with Spark."""
    # Step 1: Download Ensembl mapping files from FTP
    downloaded_files = download_ensembl_files()
    
    # Step 2: Upload files to object storage
    uploaded_files = upload_to_object_storage(downloaded_files)
    
    # Step 3: Process files with Spark and load into table
    success = run_spark_job(uploaded_files)
    
    if not success:
        raise RuntimeError("Spark job failed to process Ensembl mapping files")
    
    print("ETL pipeline completed successfully")

if __name__ == "__main__":
    etl_import_ensembl()