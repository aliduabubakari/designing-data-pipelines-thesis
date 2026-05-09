import os
from dagster import op, job, resource, Field, String
import requests
import boto3
from botocore.exceptions import ClientError
import hashlib
import subprocess
from typing import List

# Minimal resource stubs
@resource(config_schema={
    'ftp_base_url': Field(String, default_value='http://ftp.ensembl.org/pub/current_tsv/homo_sapiens'),
    's3_bucket': Field(String, default_value='cqgc-app-datalake'),
    's3_prefix': Field(String, default_value='raw/landing/ensembl/')
})
def ensembl_resource(context):
    return context.resource_config

@resource(config_schema={
    'spark_class': Field(String, default_value='bio.ferlab.datalake.spark3.publictables.ImportPublicTable'),
    'spark_config': Field(String, default_value='config-etl-large'),
    'table_name': Field(String, default_value='ensembl_mapping'),
    'steps': Field(String, default_value='default'),
    'app_name': Field(String, default_value='etl_import_ensembl_table')
})
def spark_resource(context):
    return context.resource_config

@op(required_resource_keys={'ensembl'})
def download_ensembl_files(context):
    """Download Ensembl mapping files from FTP and upload to S3"""
    config = context.resources.ensembl
    ftp_base_url = config['ftp_base_url']
    s3_bucket = config['s3_bucket']
    s3_prefix = config['s3_prefix']
    
    types = ['canonical', 'ena', 'entrez', 'refseq', 'uniprot']
    downloaded_files = []
    
    # Download CHECKSUMS file first
    checksums_url = f"{ftp_base_url}/CHECKSUMS"
    checksums_response = requests.get(checksums_url)
    checksums_response.raise_for_status()
    
    # Parse checksums to get current versions
    checksums = {}
    for line in checksums_response.text.split('\n'):
        if line.strip():
            parts = line.split()
            if len(parts) >= 2:
                checksums[parts[1]] = parts[0]
    
    # Initialize S3 client
    s3_client = boto3.client('s3')
    
    for file_type in types:
        filename = f"Homo_sapiens.GRCh38.{file_type}.tsv.gz"
        file_url = f"{ftp_base_url}/{filename}"
        
        # Check if file exists in checksums
        if filename not in checksums:
            context.log.warning(f"File {filename} not found in CHECKSUMS")
            continue
            
        expected_md5 = checksums[filename]
        
        # Download file
        response = requests.get(file_url)
        response.raise_for_status()
        
        # Verify checksum
        file_content = response.content
        actual_md5 = hashlib.md5(file_content).hexdigest()
        
        if actual_md5 != expected_md5:
            context.log.error(f"Checksum mismatch for {filename}")
            continue
            
        # Upload to S3
        s3_key = f"{s3_prefix}{filename}"
        try:
            s3_client.put_object(
                Bucket=s3_bucket,
                Key=s3_key,
                Body=file_content
            )
            context.log.info(f"Uploaded {filename} to S3")
            downloaded_files.append(s3_key)
        except ClientError as e:
            context.log.error(f"Failed to upload {filename} to S3: {e}")
            
    return downloaded_files

@op(required_resource_keys={'spark'})
def process_with_spark(context, s3_files: List[str]):
    """Process Ensembl mapping files with Spark"""
    config = context.resources.spark
    spark_class = config['spark_class']
    spark_config = config['spark_config']
    table_name = config['table_name']
    steps = config['steps']
    app_name = config['app_name']
    
    # Construct Spark submit command
    spark_cmd = [
        'spark-submit',
        '--class', spark_class,
        '--master', 'yarn',
        '--deploy-mode', 'cluster',
        '--conf', f'spark.app.name={app_name}',
        '--conf', f'spark.submit.deployMode=cluster',
        f'--{spark_config}',
        '--table-name', table_name,
        '--steps', steps,
        '--files', ','.join(s3_files)
    ]
    
    context.log.info(f"Executing Spark command: {' '.join(spark_cmd)}")
    
    try:
        result = subprocess.run(spark_cmd, capture_output=True, text=True, check=True)
        context.log.info(f"Spark job completed successfully: {result.stdout}")
        return True
    except subprocess.CalledProcessError as e:
        context.log.error(f"Spark job failed: {e.stderr}")
        raise e

@job(
    resource_defs={
        'ensembl': ensembl_resource,
        'spark': spark_resource
    }
)
def etl_import_ensembl():
    """ETL pipeline for importing Ensembl genomic data"""
    s3_files = download_ensembl_files()
    process_with_spark(s3_files)

if __name__ == '__main__':
    etl_import_ensembl.execute_in_process()