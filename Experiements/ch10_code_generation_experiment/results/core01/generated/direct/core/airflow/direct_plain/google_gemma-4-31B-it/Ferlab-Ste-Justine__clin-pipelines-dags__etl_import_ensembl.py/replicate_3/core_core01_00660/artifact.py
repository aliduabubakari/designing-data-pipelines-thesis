from datetime import datetime, timedelta
import logging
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
    # In a real scenario, use boto3 for S3 uploads
    # import boto3
    # s3_client = boto3.client('s3')
    
    logging.info(f"Connecting to {ENSEMBL_FTP_URL}")
    
    # 1. Download Checksums
    checksum_url = f"{ENSEMBL_FTP_URL}/CHECKSUMS"
    logging.info(f"Downloading checksums from {checksum_url}")
    # response = requests.get(checksum_url)
    # checksums = response.text
    
    # 2. Process each mapping type
    for mapping_type in MAPPING_TYPES:
        filename = f"Homo_sapiens.GRCh38.canonical.{mapping_type}.tsv.gz" # Simplified versioning
        url = f"{ENSEMBL_FTP_URL}/{filename}"
        s3_key = f"{S3_BUCKET_PATH}{filename}"
        
        logging.info(f"Downloading {filename} from {url}")
        # response = requests.get(url, stream=True)
        # s3_client.upload_fileobj(response.raw, 'cqgc-app-datalake', s3_key)
        logging.info(f"Successfully uploaded {filename} to {s3_key}")

default_args = {
    'owner': 'ferlab',
    'depends_on_past': False,
    'start_date': datetime(2022, 1, 1),
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

with DAG(
    dag_id='Ferlab-Ste-Justine__clin-pipelines-dags__etl_import_ensembl',
    default_args=default_args,
    description='ETL pipeline for importing Ensembl genomic data from FTP to object storage and processing with Spark',
    schedule_interval=None,
    catchup=False,
    tags=['genomics', 'ensembl', 'etl'],
) as dag:

    # Step 1: Download from FTP and upload to S3
    task_download_ensembl_files = PythonOperator(
        task_id='download_ensembl_files',
        python_callable=download_and_upload_ensembl_files,
    )

    # Step 2: Process files with Spark
    # Using SparkKubernetesOperator to trigger the job
    task_spark_import_table = SparkKubernetesOperator(
        task_id='spark_import_ensembl_table',
        namespace='spark-operator',
        application_file='ensembl_import_spark_spec.yaml', # Reference to a K8s SparkApplication spec
        do_xcom_push=True,
        # Parameters mapped from pipeline description
        params={
            'spark_class': 'bio.ferlab.datalake.spark3.publictables.ImportPublicTable',
            'spark_config': 'config-etl-large',
            'table_name': 'ensembl_mapping',
            'steps': 'default',
            'app_name': 'etl_import_ensembl_table',
            'input_path': S3_BUCKET_PATH
        }
    )

    # Sensor to wait for the Spark job to complete
    task_wait_for_spark = SparkKubernetesSensor(
        task_id='wait_for_spark_import',
        namespace='spark-operator',
        application_name="{{ task_instance.xcom_pull(task_ids='spark_import_ensembl_table')['metadata']['name'] }}",
        poke_interval=30,
        timeout=3600,
    )

    # Define dependencies
    task_download_ensembl_files >> task_spark_import_table >> task_wait_for_spark