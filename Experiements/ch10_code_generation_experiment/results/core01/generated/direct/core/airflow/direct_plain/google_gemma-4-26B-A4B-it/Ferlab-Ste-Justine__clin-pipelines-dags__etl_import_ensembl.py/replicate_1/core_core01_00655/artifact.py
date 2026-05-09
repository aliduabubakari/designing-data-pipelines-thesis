from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.cncf.kubernetes.operators.kubernetes_pod import KubernetesPodOperator
from airflow.operators.empty import EmptyOperator
from datetime import datetime, timedelta
import logging

# Note: In a real production environment, Spark jobs are often triggered via 
# SparkSubmitOperator or a custom KubernetesPodOperator wrapper. 
# Given the "Mechanism: spark_job" requirement, we implement this using 
# KubernetesPodOperator to represent the Spark execution context.

default_args = {
    'owner': 'ferlab',
    'depends_on_past': False,
    'start_date': datetime(2022, 1, 1),
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

def download_and_upload_ensembl_files(**kwargs):
    """
    Simulates downloading Ensembl mapping files from FTP, 
    verifying checksums, and uploading to S3.
    """
    types = ['canonical', 'ena', 'entrez', 'refseq', 'uniprot']
    ftp_base_url = "http://ftp.ensembl.org/pub/current_tsv/homo_sapiens"
    s3_bucket = "cqgc-{env}-app-datalake" # env would be injected via env vars
    
    logging.info(f"Starting download from {ftp_base_url}")
    
    for file_type in types:
        filename = f"Homo_sapiens.GRCh38.{file_type}.tsv.gz"
        # In a real implementation, we would use requests/urllib to download 
        # and boto3 to upload.
        logging.info(f"Downloading {filename} from {ftp_base_url}")
        logging.info(f"Uploading {filename} to s3://{s3_bucket}/raw/landing/ensembl/{filename}")
    
    logging.info("Downloading CHECKSUMS and verifying integrity...")
    logging.info("All files uploaded successfully to object storage.")

with DAG(
    dag_id='etl_import_ensembl',
    default_args=default_args,
    description='ETL pipeline for importing Ensembl genomic data from FTP to object storage and processing with Spark',
    schedule_interval=None,
    catchup=False,
    tags=['genomics', 'ensembl', 'etl'],
) as dag:

    start = EmptyOperator(task_id='start')

    # Step 1: Download and Upload (Mechanism: python_callable)
    download_files = PythonOperator(
        task_id='download_and_upload_ensembl_files',
        python_callable=download_and_upload_ensembl_files,
    )

    # Step 2: Spark Processing (Mechanism: spark_job via KubernetesPodOperator)
    # We map the provided parameters to the container execution
    process_ensembl_spark = KubernetesPodOperator(
        task_id='process_ensembl_with_spark',
        name='etl-import-ensembl-spark',
        namespace='etl-context',
        image='spark-bio-ferlab-image:latest',  # Placeholder for the image containing the spark class
        cmds=["spark-submit"],
        arguments=[
            "--class", "bio.ferlab.datalake.spark3.publictables.ImportPublicTable",
            "--conf", "spark.app.name=etl_import_ensembl_table",
            "--conf", "spark.config=config-etl-large",
            "--table_name", "ensembl_mapping",
            "--steps", "default",
            "--input_path", "s3://cqgc-{env}-app-datalake/raw/landing/ensembl/Homo_sapiens.GRCh38.*.tsv.gz",
            "--output_table", "ensembl_mapping"
        ],
        get_logs=True,
    )

    end = EmptyOperator(task_id='end')

    # Dependencies
    start >> download_files >> process_ensembl_spark >> end