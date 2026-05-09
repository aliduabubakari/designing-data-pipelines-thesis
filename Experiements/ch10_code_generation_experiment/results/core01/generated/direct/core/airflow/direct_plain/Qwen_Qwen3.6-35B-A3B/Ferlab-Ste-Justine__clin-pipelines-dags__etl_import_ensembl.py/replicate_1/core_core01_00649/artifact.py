from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.cncf.kubernetes.operators.pod import KubernetesPodOperator
import os
import ftplib
import hashlib
import boto3
from io import BytesIO

default_args = {
    "owner": "airflow",
    "depends_on_past": False,
    "email_on_failure": False,
    "email_on_retry": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
}

with DAG(
    dag_id="etl_import_ensembl",
    default_args=default_args,
    description="ETL pipeline for importing Ensembl genomic data from FTP to object storage and processing with Spark",
    schedule_interval=None,
    start_date=datetime(2022, 1, 1),
    catchup=False,
    tags=["genomics", "etl", "ensembl"],
) as dag:

    def download_verify_upload_ensembl_files(**context):
        ftp_host = "ftp.ensembl.org"
        remote_dir = "/pub/current_tsv/homo_sapiens"
        file_types = ["canonical", "ena", "entrez", "refseq", "uniprot"]
        s3_bucket = os.environ.get("S3_BUCKET", "cqgc-app-datalake")
        s3_prefix = "raw/landing/ensembl"

        ftp = ftplib.FTP(ftp_host)
        ftp.login()
        ftp.cwd(remote_dir)

        checksums_content = BytesIO()
        ftp.retrbinary("RETR CHECKSUMS", checksums_content.write)
        checksums_content.seek(0)
        checksums = {}
        for line in checksums_content.read().decode().splitlines():
            if line.startswith("MD5"):
                parts = line.split()
                if len(parts) >= 2:
                    checksums[parts[1]] = parts[0]

        for ftype in file_types:
            filename = f"Homo_sapiens.GRCh38.{ftype}.tsv.gz"
            local_path = f"/tmp/{filename}"
            with open(local_path, "wb") as f:
                ftp.retrbinary(f"RETR {filename}", f.write)

            md5_hash = hashlib.md5(open(local_path, "rb").read()).hexdigest()
            if filename in checksums and md5_hash != checksums[filename]:
                raise ValueError(f"Checksum mismatch for {filename}")

            s3_key = f"{s3_prefix}/{filename}"
            s3_client = boto3.client("s3")
            s3_client.upload_file(local_path, s3_bucket, s3_key)
            os.remove(local_path)

        ftp.quit()

    download_task = PythonOperator(
        task_id="download_verify_upload_ensembl_files",
        python_callable=download_verify_upload_ensembl_files,
    )

    spark_task = KubernetesPodOperator(
        task_id="process_ensembl_with_spark",
        name="etl_import_ensembl_table",
        image="apache/spark:3.3.1",
        namespace="default",
        cmds=["spark-submit"],
        arguments=[
            "--class", "bio.ferlab.datalake.spark3.publictables.ImportPublicTable",
            "--conf", "spark.app.name=etl_import_ensembl_table",
            "s3a://cqgc-app-datalake/raw/landing/ensembl/",
            "--table_name", "ensembl_mapping",
            "--steps", "default"
        ],
        get_logs=True,
        do_xcom_push=False,
    )

    download_task >> spark_task