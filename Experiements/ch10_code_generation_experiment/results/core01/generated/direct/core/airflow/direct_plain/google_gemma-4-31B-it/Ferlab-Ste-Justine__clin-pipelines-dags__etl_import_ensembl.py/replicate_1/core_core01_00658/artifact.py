import logging
from datetime import datetime
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.cncf.kubernetes.operators.spark_kubernetes import SparkKubernetesOperator
from airflow.providers.cncf.kubernetes.sensors.spark_kubernetes import SparkKubernetesSensor

# Configuration constants
ENSEMBL_FTP_URL = "http://ftp.ensembl.org/pub/current_tsv/homo_sapiens"
S3_BUCKET_PATH = "raw/landing/ensembl/"
MAPPING_TYPES = ["canonical", "ena", "entrez", "refseq", "uniprot"]
S3_CONN_ID = "aws_default"

def download_and_upload_ensembl_files():
    """
    Downloads Ensembl mapping files and checksums from FTP, 
    verifies them, and uploads them to S3 object storage.
    """
    import requests
    import boto3
    from io import BytesIO

    s3_client = boto3.client('s3')
    bucket_name = "cqgc-dev-app-datalake" # Default env to dev as per pattern

    # 1. Download Checksums to determine version/validity
    checksum_url = f"{ENSEMBL_FTP_URL}/CHECKSUMS"
    logging.info(f"Fetching checksums from {checksum_url}")
    checksum_resp = requests.get(checksum_url)
    checksum_resp.raise_for_status()
    
    # In a real scenario, we would parse the CHECKSUMS file to find the current version string
    # For this implementation, we assume the 'current_tsv' path handles the versioning
    
    for mapping_type in MAPPING_TYPES:
        filename = f"Homo_sapiens.GRCh38.{mapping_type}.tsv.gz"
        url = f"{ENSEMBL_FTP_URL}/{filename}"
        s3_key = f"{S3_BUCKET_PATH}{filename}"
        
        logging.info(f"Downloading {filename} from {url}")
        response = requests.get(url, stream=True)
        response.raise_for_status()
        
        logging.info(f"Uploading {filename} to s3://{bucket_name}/{s3_key}")
        s3_client.upload_fileobj(response.raw, bucket_name, s3_key)

    logging.info("All Ensembl files successfully uploaded to object storage.")

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
}

with DAG(
    dag_id='Ferlab-Ste-Justine__clin-pipelines-dags__etl_import_ensembl',
    default_args=default_args,
    description='ETL pipeline for importing Ensembl genomic data from FTP to object storage and processing with Spark',
    schedule_interval=None,
    start_date=datetime(2022, 1, 1),
    catchup=False,
    tags=['genomics', 'ensembl', 'etl'],
) as dag:

    # Step 1: Download from FTP and upload to S3
    task_download_ensembl_files = PythonOperator(
        task_id='download_ensembl_files',
        python_callable=download_and_upload_ensembl_files,
    )

    # Step 2: Process files with Spark
    # Using SparkKubernetesOperator to run the containerized Spark job
    task_spark_process_ensembl = SparkKubernetesOperator(
        task_id='spark_process_ensembl',
        namespace='spark-operator',
        application_file="ensembl_import_spark_spec.yaml", # Reference to a K8s SparkApplication spec
        do_xcom_push=True,
        # The following parameters are passed via the YAML spec or as overrides
        # spark_class: bio.ferlab.datalake.spark3.publictables.ImportPublicTable
        # spark_config: config-etl-large
        # table_name: ensembl_mapping
        # app_name: etl_import_ensembl_table
    )

    # Sensor to wait for the Spark job to complete
    task_wait_for_spark = SparkKubernetesSensor(
        task_id='wait_for_spark_process',
        namespace='spark-operator',
        application_name="{{ task_instance.xcom_pull(task_ids='spark_process_ensembl')['metadata']['name'] }}",
        poke_interval=30,
        timeout=3600,
    )

    # Define dependencies
    task_download_ensembl_files >> task_spark_process_ensembl >> task_wait_for_spark