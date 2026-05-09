"""
ETL pipeline for importing Ensembl genomic data from FTP to object storage
and processing with Spark.

Pipeline ID: Ferlab-Ste-Justine__clin-pipelines-dags__etl_import_ensembl.py
"""

from datetime import datetime, timedelta
import os
import tempfile
import hashlib
import ftplib
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.cncf.kubernetes.operators.kubernetes_pod import KubernetesPodOperator
from airflow.providers.amazon.aws.hooks.s3 import S3Hook


default_args = {
    'owner': 'ferlab-ste-justine',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}


def download_and_upload_ensembl_files(**context):
    """
    Download Ensembl mapping files from FTP, check for new versions,
    and upload to object storage.

    Downloads files:
    - Homo_sapiens.GRCh38.{version}.canonical.tsv.gz
    - Homo_sapiens.GRCh38.{version}.ena.tsv.gz
    - Homo_sapiens.GRCh38.{version}.entrez.tsv.gz
    - Homo_sapiens.GRCh38.{version}.refseq.tsv.gz
    - Homo_sapiens.GRCh38.{version}.uniprot.tsv.gz
    """
    ensembl_ftp_host = "ftp.ensembl.org"
    ensembl_ftp_path = "/pub/current_tsv/homo_sapiens"
    file_types = ["canonical", "ena", "entrez", "refseq", "uniprot"]

    env = os.environ.get('ENVIRONMENT', 'dev')
    s3_bucket = f"cqgc-{env}-app-datalake"
    s3_prefix = "raw/landing/ensembl/"

    s3_hook = S3Hook(aws_conn_id='aws_default')

    ftp = ftplib.FTP(ensembl_ftp_host)
    ftp.login()
    ftp.cwd(ensembl_ftp_path)

    files = []
    ftp.retrlines('NLST', files.append)

    version = None
    for filename in files:
        if 'Homo_sapiens.GRCh38' in filename and '.canonical.tsv.gz' in filename:
            parts = filename.split('.')
            for i, part in enumerate(parts):
                if part == 'GRCh38' and i + 1 < len(parts):
                    version = parts[i + 1]
                    break
            if version:
                break

    if not version:
        ftp.quit()
        raise ValueError("Could not determine Ensembl version from FTP directory")

    checksums = {}
    with tempfile.NamedTemporaryFile(mode='wb', delete=False) as checksum_file:
        ftp.retrbinary('RETR CHECKSUMS', checksum_file.write)
        checksum_path = checksum_file.name

    with open(checksum_path, 'r') as f:
        for line in f:
            parts = line.strip().split(None, 1)
            if len(parts) == 2:
                checksums[parts[1]] = parts[0]
    os.remove(checksum_path)

    for file_type in file_types:
        filename = f"Homo_sapiens.GRCh38.{version}.{file_type}.tsv.gz"
        local_path = os.path.join(tempfile.gettempdir(), filename)
        s3_key = f"{s3_prefix}{filename}"

        with open(local_path, 'wb') as f:
            ftp.retrbinary(f'RETR {filename}', f.write)

        if filename in checksums:
            with open(local_path, 'rb') as f:
                computed_md5 = hashlib.md5(f.read()).hexdigest()
                expected_md5 = checksums[filename]
                if computed_md5 != expected_md5:
                    os.remove(local_path)
                    ftp.quit()
                    raise ValueError(
                        f"Checksum mismatch for {filename}: "
                        f"expected {expected_md5}, got {computed_md5}"
                    )

        s3_hook.load_file(
            filename=local_path,
            key=s3_key,
            bucket_name=s3_bucket,
            replace=True
        )

        os.remove(local_path)

    ftp.quit()

    context['ti'].xcom_push(key='ensembl_version', value=version)

    return version


with DAG(
    dag_id='etl_import_ensembl',
    default_args=default_args,
    description='ETL pipeline for importing Ensembl genomic data from FTP to object storage and processing with Spark',
    schedule_interval=None,
    start_date=datetime(2022, 1, 1),
    catchup=False,
    tags=['genomics', 'etl', 'ensembl'],
) as dag:

    download_ensembl_files = PythonOperator(
        task_id='download_ensembl_files',
        python_callable=download_and_upload_ensembl_files,
    )

    env = os.environ.get('ENVIRONMENT', 'dev')

    process_ensembl_table = KubernetesPodOperator(
        task_id='process_ensembl_table',
        name='etl-import-ensembl-table',
        namespace='etl',
        image='spark:3.3.0',
        cmds=['spark-submit'],
        arguments=[
            '--class', 'bio.ferlab.datalake.spark3.publictables.ImportPublicTable',
            '--master', 'k8s://https://kubernetes.default.svc',
            '--deploy-mode', 'cluster',
            '--name', 'etl_import_ensembl_table',
            '--conf', 'spark.kubernetes.namespace=etl',
            '/opt/spark/jars/datalake-spark-jars.jar',
            '--table-name', 'ensembl_mapping',
            '--steps', 'default',
            '--config', 'config-etl-large',
        ],
        in_cluster=True,
        get_logs=True,
        startup_timeout_seconds=300,
    )

    download_ensembl_files >> process_ensembl_table