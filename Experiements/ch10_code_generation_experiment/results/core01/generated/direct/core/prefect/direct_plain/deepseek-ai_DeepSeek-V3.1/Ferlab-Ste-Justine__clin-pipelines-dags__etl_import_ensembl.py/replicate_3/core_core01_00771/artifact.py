import asyncio
import hashlib
import os
from typing import List

import boto3
import requests
from prefect import flow, task
from prefect.blocks.system import Secret
from prefect_aws import AwsCredentials

FTP_BASE_URL = "http://ftp.ensembl.org/pub/current_tsv/homo_sapiens"
FILE_TYPES = ["canonical", "ena", "entrez", "refseq", "uniprot"]
BUCKET_PREFIX = "raw/landing/ensembl/"


@task
async def download_checksums() -> str:
    checksums_url = f"{FTP_BASE_URL}/CHECKSUMS"
    response = requests.get(checksums_url)
    response.raise_for_status()
    return response.text


@task
async def download_ensembl_file(file_type: str) -> str:
    filename = f"Homo_sapiens.GRCh38.{{version}}.{file_type}.tsv.gz"
    file_url = f"{FTP_BASE_URL}/{filename}"
    local_path = f"/tmp/{filename}"
    response = requests.get(file_url)
    response.raise_for_status()
    with open(local_path, "wb") as f:
        f.write(response.content)
    return local_path


@task
async def upload_to_s3(local_path: str, file_type: str) -> str:
    aws_creds = await AwsCredentials.load("datalake-credentials")
    s3_client = boto3.client(
        "s3",
        aws_access_key_id=aws_creds.aws_access_key_id,
        aws_secret_access_key=aws_creds.aws_secret_access_key.get_secret_value(),
        region_name=aws_creds.region_name,
    )
    filename = os.path.basename(local_path)
    s3_key = f"{BUCKET_PREFIX}{filename}"
    bucket_name = "cqgc-prod-app-datalake"  # Adjust based on environment if needed
    s3_client.upload_file(local_path, bucket_name, s3_key)
    return s3_key


@task
async def process_with_spark(s3_keys: List[str]) -> bool:
    # Placeholder for Spark job submission
    # In practice, this would use a Kubernetes job, EMR step, or similar
    print(f"Processing files with Spark: {s3_keys}")
    return True


@flow
async def etl_import_ensembl():
    checksums = await download_checksums()
    download_tasks = []
    for file_type in FILE_TYPES:
        download_tasks.append(download_ensembl_file.submit(file_type))

    local_paths = await asyncio.gather(*[task.result() for task in download_tasks])

    upload_tasks = []
    for local_path, file_type in zip(local_paths, FILE_TYPES):
        upload_tasks.append(upload_to_s3.submit(local_path, file_type))

    s3_keys = await asyncio.gather(*[task.result() for task in upload_tasks])

    await process_with_spark(s3_keys)


if __name__ == "__main__":
    # Manual execution - for scheduling, use Prefect deployment with manual trigger
    asyncio.run(etl_import_ensembl())