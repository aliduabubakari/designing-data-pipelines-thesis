from datetime import datetime, timedelta
import os
import ftplib
import hashlib
import boto3
from botocore.exceptions import ClientError
import logging

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.cncf.kubernetes.operators.pod import KubernetesPodOperator

logger = logging.getLogger(__name__)

default_args = {
    "owner": "airflow",
    "depends_on_past": False,
    "email_on_failure": False,
    "email_on_retry": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
}

def download_and_upload_ensembl_files(**context):
    ftp_url = "ftp.ensembl.org"
    ftp_path = "/pub/current_tsv/homo_sapiens"
    env = os.getenv("ENV", "dev")
    bucket_name = f"cqgc-{env}-app-datalake"
    s3_prefix = "raw/landing/ensembl"
    file_types = ["canonical", "ena", "entrez", "refseq", "uniprot"]

    logger.info(f"Connecting to FTP: {ftp_url}{ftp_path}")
    ftp = ftplib.FTP(ftp_url)
    ftp.login()
    ftp.cwd(ftp_path)

    checksums_content = []
    ftp.retrlines("RETR CHECKSUMS", checksums_content.append)
    checksums = {line.split()[0]: line.split()[1] for line in checksums_content if line}

    s3_client = boto3.client("s3")
    for ftype in file_types:
        filename = f"Homo_sapiens.GRCh38.{ftype}.tsv.gz"
        local_path = f"/tmp/{filename}"

        logger.info(f"Downloading {filename} from FTP")
        with open(local_path, "wb") as f:
            ftp.retrbinary(f"RETR {filename}", f.write)

        md5 = hashlib.md5(open(local_path, "rb").read()).hexdigest()
        expected = checksums.get(filename)
        if expected and md5 != expected:
            raise ValueError(f"Checksum mismatch for {filename}: expected {expected}, got {md5}")

        s3_key = f"{s3_prefix}/{filename}"
        logger.info(f"Uploading {filename} to s3://{bucket_name}/{s3_key}")
        s3_client.upload_file(local_path, bucket_name, s3_key)
        os.remove(local_path)

    ftp.quit()
    context["ti"].xcom_push(key="s3_prefix", value=f"s3://{bucket_name}/{s3_prefix}")

with DAG(
    dag_id="etl_import_ensembl",
    default_args=default_args,
    description="ETL pipeline for importing Ensembl genomic data from FTP to object storage and processing with Spark",
    schedule_interval=None,
    start_date=datetime(2022, 1, 1),
    catchup=False,
    tags=["genomics", "etl", "ensembl"],
) as dag:

    download_task = PythonOperator(
        task_id="download_and_upload_ensembl",
        python_callable=download_and_upload_ensembl_files,
    )

    process_spark_task = KubernetesPodOperator(
        task_id="process_ensembl_with_spark",
        name="etl_import_ensembl_table",
        image="apache/spark:3.4.1",
        namespace="default",
        cmds=["spark-submit"],
        arguments=[
            "--class", "bio.ferlab.datalake.spark3.publictables.ImportPublicTable",
            "--conf", "spark.app.name=etl_import_ensembl_table",
            "--conf", "spark.config=config-etl-large",
            "--conf", "spark.sql.catalogImplementation=hive",
            "--conf", "spark.hadoop.fs.s3a.impl=org.apache.hadoop.fs.s3a.S3AFileSystem",
            "{{ ti.xcom_pull(task_ids='download_and_upload_ensembl', key='s3_prefix') }}"
        ],
        get_logs=True,
        do_xcom_push=False,
        in_cluster=True,
        config_file=None,
    )

    download_task >> process_spark_task