import os
import ftplib
import hashlib
import io
from datetime import datetime

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.amazon.aws.hooks.s3 import S3Hook
from airflow.providers.apache.spark.operators.spark_submit import SparkSubmitOperator


def download_and_upload_ensembl_files(**kwargs):
    ftp_host = "ftp.ensembl.org"
    ftp_dir = "/pub/current_tsv/homo_sapiens"
    env = os.environ.get("ENV", "dev")
    bucket = f"cqgc-{env}-app-datalake"
    s3_prefix = "raw/landing/ensembl/"
    file_types = ["canonical", "ena", "entrez", "refseq", "uniprot"]
    version = os.environ.get("ENSEMBL_VERSION", "110")

    ftp = ftplib.FTP(ftp_host)
    ftp.login()
    ftp.cwd(ftp_dir)

    checksums = {}
    with io.BytesIO() as buf:
        ftp.retrbinary("RETR CHECKSUMS", buf.write)
        buf.seek(0)
        for line in buf.read().decode("utf-8").splitlines():
            parts = line.split()
            if len(parts) >= 2 and not line.startswith("#"):
                checksums[parts[1]] = parts[0]

    s3_hook = S3Hook(aws_conn_id="aws_default")

    for ftype in file_types:
        filename = f"Homo_sapiens.GRCh38.{version}.{ftype}.tsv.gz"
        expected_md5 = checksums.get(filename)

        with io.BytesIO() as buf:
            ftp.retrbinary(f"RETR {filename}", buf.write)
            buf.seek(0)
            data = buf.read()

        if expected_md5:
            actual_md5 = hashlib.md5(data).hexdigest()
            if actual_md5 != expected_md5:
                raise RuntimeError(f"Checksum mismatch for {filename}: expected {expected_md5}, got {actual_md5}")

        s3_key = f"{s3_prefix}{filename}"
        s3_hook.load_bytes(data, key=s3_key, bucket_name=bucket, replace=True)

    ftp.quit()
    return f"Successfully uploaded {len(file_types)} files to s3://{bucket}/{s3_prefix}"


default_args = {
    "owner": "airflow",
    "start_date": datetime(2022, 1, 1),
    "retries": 1,
    "retry_delay": 5,
}

with DAG(
    dag_id="etl_import_ensembl",
    default_args=default_args,
    schedule_interval=None,
    catchup=False,
    description="ETL pipeline for importing Ensembl genomic data from FTP to object storage and processing with Spark",
    tags=["genomics", "etl", "ensembl"],
) as dag:

    download_task = PythonOperator(
        task_id="download_and_upload_ensembl_files",
        python_callable=download_and_upload_ensembl_files,
    )

    spark_task = SparkSubmitOperator(
        task_id="process_ensembl_to_table",
        application="spark_app.jar",
        app_name="etl_import_ensembl_table",
        conn_id="spark_default",
        conf={
            "spark.config": "config-etl-large",
            "table_name": "ensembl_mapping",
            "steps": "default"
        },
        spark_class="bio.ferlab.datalake.spark3.publictables.ImportPublicTable",
        spark_args=[
            "s3://cqgc-dev-app-datalake/raw/landing/ensembl/Homo_sapiens.GRCh38.*.tsv.gz"
        ],
        verbose=True,
    )

    download_task >> spark_task