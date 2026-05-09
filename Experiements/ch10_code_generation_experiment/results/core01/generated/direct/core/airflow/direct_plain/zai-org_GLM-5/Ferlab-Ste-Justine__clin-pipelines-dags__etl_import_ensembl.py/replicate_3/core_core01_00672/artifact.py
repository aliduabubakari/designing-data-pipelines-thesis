"""
ETL pipeline for importing Ensembl genomic data from FTP to object storage and processing with Spark.
Pipeline ID: Ferlab-Ste-Justine__clin-pipelines-dags__etl_import_ensembl.py
"""

from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.cncf.kubernetes.operators.kubernetes_pod import KubernetesPodOperator
import requests
import os
import tempfile
import boto3
import re

default_args = {
    'owner': 'ferlab',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 2,
    'retry_delay': timedelta(minutes=5),
}

ENSEMBL_FTP_BASE_URL = "http://ftp.ensembl.org/pub/current_tsv/homo_sapiens/"
FILE_TYPES = ['canonical', 'ena', 'entrez', 'refseq', 'uniprot']
S3_BUCKET = os.environ.get('S3_BUCKET', 'cqgc-dev-app-datalake')
S3_PREFIX = 'raw/landing/ensembl/'


def download_and_upload_ensembl_files(**context):
    """
    Download Ensembl mapping files from FTP, check for new versions,
    and upload to object storage (S3).
    """
    s3_client = boto3.client('s3')
    
    # Fetch CHECKSUMS file to determine version
    checksums_url = f"{ENSEMBL_FTP_BASE_URL}CHECKSUMS"
    response = requests.get(checksums_url, timeout=60)
    response.raise_for_status()
    checksums_content = response.text
    
    # Parse version from checksums file
    version = None
    for line in checksums_content.split('\n'):
        if 'Homo_sapiens.GRCh38' in line:
            match = re.search(r'GRCh38\.(\d+)', line)
            if match:
                version = match.group(1)
                break
    
    if not version:
        # Fallback to current date-based version
        version = datetime.now().strftime('%Y%m')
    
    # Download and upload each file type
    downloaded_files = []
    for file_type in FILE_TYPES:
        filename = f"Homo_sapiens.GRCh38.{version}.{file_type}.tsv.gz"
        download_url = f"{ENSEMBL_FTP_BASE_URL}{filename}"
        
        # Download file to temporary location
        with tempfile.NamedTemporaryFile(delete=False, suffix='.gz') as tmp_file:
            tmp_path = tmp_file.name
            response = requests.get(download_url, stream=True, timeout=300)
            response.raise_for_status()
            
            for chunk in response.iter_content(chunk_size=8192):
                if chunk:
                    tmp_file.write(chunk)
        
        # Upload to S3 with standardized naming (without version)
        s3_key = f"{S3_PREFIX}Homo_sapiens.GRCh38.{file_type}.tsv.gz"
        s3_client.upload_file(tmp_path, S3_BUCKET, s3_key)
        
        # Clean up temporary file
        os.unlink(tmp_path)
        
        downloaded_files.append({
            'file_type': file_type,
            's3_key': s3_key,
            'version': version
        })
    
    # Push metadata to XCom for downstream tasks
    context['ti'].xcom_push(key='version', value=version)
    context['ti'].xcom_push(key='downloaded_files', value=downloaded_files)
    
    return {
        'version': version,
        'files_uploaded': len(downloaded_files),
        'bucket': S3_BUCKET,
        'prefix': S3_PREFIX
    }


with DAG(
    dag_id='etl_import_ensembl',
    default_args=default_args,
    description='ETL pipeline for importing Ensembl genomic data from FTP to object storage and processing with Spark',
    schedule_interval=None,
    start_date=datetime(2022, 1, 1),
    catchup=False,
    tags=['genomics', 'etl', 'ensembl', 'ferlab'],
    doc_md="""
    ## ETL Import Ensembl Pipeline
    
    This pipeline performs the following operations:
    1. Downloads Ensembl mapping files from FTP (canonical, ena, entrez, refseq, uniprot)
    2. Uploads files to S3 object storage
    3. Processes files with Spark and loads into ensembl_mapping table
    
    ### Data Artifacts
    - Input: Ensembl FTP (ftp.ensembl.org)
    - Output: ensembl_mapping table in data warehouse
    """,
) as dag:
    
    download_ensembl_files = PythonOperator(
        task_id='download_ensembl_files',
        python_callable=download_and_upload_ensembl_files,
        doc_md="""
        Download Ensembl mapping files from FTP, check for new versions,
        and upload to object storage.
        
        Downloads the following file types:
        - canonical
        - ena
        - entrez
        - refseq
        - uniprot
        """,
    )
    
    process_ensembl_table = KubernetesPodOperator(
        task_id='process_ensembl_table',
        name='etl-import-ensembl-table',
        namespace=os.environ.get('KUBERNETES_NAMESPACE', 'default'),
        image=os.environ.get('SPARK_IMAGE', 'spark:3.3.0'),
        cmds=['spark-submit'],
        arguments=[
            '--class', 'bio.ferlab.datalake.spark3.publictables.ImportPublicTable',
            '--master', 'k8s://https://kubernetes.default.svc:443',
            '--deploy-mode', 'cluster',
            '--conf', 'spark.kubernetes.container.image={{ var.value.get("spark_image", "spark:3.3.0") }}',
            '--conf', f'spark.kubernetes.namespace={os.environ.get("KUBERNETES_NAMESPACE", "default")}',
            '--conf', 'spark.executor.instances=2',
            '--conf', 'spark.executor.memory=4g',
            '--conf', 'spark.driver.memory=2g',
            '--conf', f'spark.app.name=etl_import_ensembl_table',
            '--conf', f'spark.hadoop.fs.s3a.bucket.cqgc-{os.environ.get("ENV", "dev")}-app-datalake.aws.credentials.provider=com.amazonaws.auth.InstanceProfileCredentialsProvider',
            '/opt/spark/jars/datalake-spark.jar',
            '--table-name', 'ensembl_mapping',
            '--input-path', f's3a://{S3_BUCKET}/{S3_PREFIX}',
            '--steps', 'default',
        ],
        config_file=os.environ.get('KUBE_CONFIG', None),
        in_cluster=True if not os.environ.get('KUBE_CONFIG') else False,
        cluster_context=None,
        get_logs=True,
        do_xcom_push=True,
        startup_timeout_seconds=300,
        env_vars={
            'SPARK_CONFIG': 'config-etl-large',
            'TABLE_NAME': 'ensembl_mapping',
            'APP_NAME': 'etl_import_ensembl_table',
        },
        doc_md="""
        Process Ensembl mapping files with Spark and load into structured table.
        
        Uses Spark class: bio.ferlab.datalake.spark3.publictables.ImportPublicTable
        Configuration: config-etl-large
        Target table: ensembl_mapping
        """,
    )
    
    # Define task dependencies (linear topology)
    download_ensembl_files >> process_ensembl_table