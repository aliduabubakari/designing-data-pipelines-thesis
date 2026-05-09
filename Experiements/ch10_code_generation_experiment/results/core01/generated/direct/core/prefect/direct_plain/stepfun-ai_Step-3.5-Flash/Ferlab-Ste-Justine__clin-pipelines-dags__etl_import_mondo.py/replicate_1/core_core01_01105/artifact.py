import os
import subprocess
import requests
import boto3
from prefect import flow, task
from datetime import datetime

# Helper function for container execution (Kubernetes)
def run_container(image: str, environment: dict, namespace: str = "default", command: list = None) -> None:
    """Run a container in Kubernetes and wait for completion."""
    job_name = f"spark-job-{int(datetime.now().timestamp())}"
    cmd = [
        "kubectl", "create", "job", job_name,
        "--image", image,
        "--namespace", namespace,
        "--restart=Never"
    ]
    
    for key, value in environment.items():
        cmd.extend(["--env", f"{key}={value}"])
    
    if command:
        cmd.extend(["--", *command])
    
    # Create job
    subprocess.run(cmd, check=True, capture_output=True)
    
    # Wait for job completion
    wait_cmd = [
        "kubectl", "wait", "--for=condition=complete",
        f"job/{job_name}", "--namespace", namespace,
        "--timeout=600s"
    ]
    try:
        subprocess.run(wait_cmd, check=True, capture_output=True)
    except subprocess.CalledProcessError:
        # Check if job failed
        status_cmd = [
            "kubectl", "get", "job", job_name,
            "--namespace", namespace,
            "-o", "jsonpath={.status.conditions[?(@.type=='Failed')].status}"
        ]
        result = subprocess.run(status_cmd, capture_output=True, text=True)
        if "True" in result.stdout:
            logs_cmd = [
                "kubectl", "logs", f"job/{job_name}",
                "--namespace", namespace
            ]
            logs = subprocess.run(logs_cmd, capture_output=True, text=True)
            raise Exception(f"Kubernetes job failed:\n{logs.stdout}")
        raise

@task
def params_validate(color: str) -> str:
    """Validate pipeline parameters."""
    allowed_colors = ["green", "blue", "yellow", "red"]
    if color not in allowed_colors:
        raise ValueError(f"Invalid color: {color}. Must be one of {allowed_colors}")
    return color

@task
def download_mondo_terms() -> dict:
    """Download Mondo OBO file from GitHub releases and upload to S3."""
    env = os.getenv("ENV", "prod")
    bucket = f"cqgc-{env}-app-datalake"
    
    # Get latest release from GitHub
    url = "https://api.github.com/repos/monarch-initiative/mondo/releases/latest"
    response = requests.get(url)
    response.raise_for_status()
    release = response.json()
    
    # Find OBO asset
    obo_asset = None
    for asset in release["assets"]:
        if asset["name"].endswith(".obo"):
            obo_asset = asset
            break
    
    if not obo_asset:
        raise Exception("No OBO file found in release assets")
    
    # Download OBO file
    obo_response = requests.get(obo_asset["browser_download_url"])
    obo_response.raise_for_status()
    obo_content = obo_response.content
    
    # Upload to S3
    s3 = boto3.client("s3")
    s3_key = "raw/landing/mondo/mondo.obo"
    s3.put_object(Bucket=bucket, Key=s3_key, Body=obo_content)
    
    return {
        "s3_path": f"s3://{bucket}/{s3_key}",
        "version": release["tag_name"]
    }

@task
def normalized_mondo_terms(s3_path: str, version: str, exclude_root: str = "MONDO:0700096") -> str:
    """Normalize Mondo terms using Spark processing in Kubernetes."""
    env = os.getenv("ENV", "prod")
    bucket = f"cqgc-{env}-app-datalake"
    output_path = f"s3://{bucket}/public/mondo_terms"
    
    environment = {
        "SPARK_CLASS": "bio.ferlab.HPOMain",
        "SPARK_CONFIG": "config-etl-medium",
        "EXCLUDE_ROOT": exclude_root,
        "INPUT_PATH": s3_path,
        "OUTPUT_PATH": output_path,
        "VERSION": version,
        "ENV": env
    }
    
    # Assuming container image is available in registry
    image = "mondo-normalizer:latest"
    run_container(image, environment, namespace="ETL")
    
    return output_path

@task
def index_mondo_terms(processed_data: str, version: str, template: str = "mondo_terms_template.json") -> str:
    """Index normalized Mondo terms to Elasticsearch using Spark."""
    env = os.getenv("ENV", "prod")
    
    environment = {
        "SPARK_CLASS": "bio.ferlab.clin.etl.es.Indexer",
        "SPARK_CONFIG": "config-etl-singleton",
        "INDEX_NAME": "mondo",
        "INDEX_TYPE": "mondo_terms",
        "CONFIG_FILE": f"config/{env}.conf",
        "INPUT_PATH": processed_data,
        "VERSION": version,
        "TEMPLATE_PATH": f"/templates/{template}",
        "ENV": env
    }
    
    image = "mondo-indexer:latest"
    run_container(image, environment)
    
    return "mondo"

@task
def publish_mondo(version: str, index: str, color: str) -> str:
    """Publish indexed Mondo data."""
    env = os.getenv("ENV", "prod")
    
    environment = {
        "COLOR": color,
        "VERSION": version,
        "INDEX": index,
        "ENV": env
    }
    
    image = "mondo-publisher:latest"
    run_container(image, environment)
    
    return f"Published Mondo index {index} version {version}"

@task
def slack(message: str) -> None:
    """Send completion notification to Slack."""
    webhook_url = os.getenv("SLACK_WEBHOOK_URL")
    if not webhook_url:
        raise Exception("SLACK_WEBHOOK_URL environment variable not set")
    
    payload = {"text": message}
    response = requests.post(webhook_url, json=payload)
    response.raise_for_status()

@flow(name="etl_import_mondo")
def etl_import_mondo(color: str = "green"):
    """
    ETL pipeline for importing Mondo ontology data.
    
    Schedule: Manual execution (see deployment for scheduling)
    """
    validated_color = params_validate(color)
    download_result = download_mondo_terms()
    normalized_result = normalized_mondo_terms(
        s3_path=download_result["s3_path"],
        version=download_result["version"]
    )
    index_result = index_mondo_terms(
        processed_data=normalized_result,
        version=download_result["version"]
    )
    publish_result = publish_mondo(
        version=download_result["version"],
        index=index_result,
        color=validated_color
    )
    slack(f"✅ Mondo ETL completed: {publish_result}")

if __name__ == "__main__":
    etl_import_mondo()