"""
ETL pipeline for importing Mondo ontology data.
Pipeline ID: Ferlab-Ste-Justine__clin-pipelines-dags__etl_import_mondo.py
"""

import os
import subprocess
import requests
from datetime import datetime
from typing import Tuple

from prefect import flow, task, get_run_logger


@task
def params_validate(color: str) -> dict:
    """
    Validate pipeline parameters.
    
    Args:
        color: Environment color indicator (e.g., 'blue', 'green')
    
    Returns:
        Validated parameters dictionary
    """
    logger = get_run_logger()
    logger.info(f"Validating parameters with color: {color}")
    
    valid_colors = ['blue', 'green', 'prod']
    if color not in valid_colors:
        logger.warning(f"Color '{color}' not in standard values: {valid_colors}")
    
    return {
        'color': color,
        'validated_at': datetime.utcnow().isoformat()
    }


@task
def download_mondo_terms() -> Tuple[str, str]:
    """
    Download Mondo OBO file from GitHub releases and upload to S3.
    
    Returns:
        Tuple of (local_file_path, version)
    """
    logger = get_run_logger()
    env = os.environ.get('ENV', 'dev')
    
    releases_url = "https://api.github.com/repos/monarch-initiative/mondo/releases/latest"
    
    try:
        response = requests.get(releases_url, timeout=30)
        response.raise_for_status()
        release_data = response.json()
        version = release_data.get('tag_name', 'latest')
        
        download_url = None
        for asset in release_data.get('assets', []):
            if asset['name'].endswith('.obo'):
                download_url = asset['browser_download_url']
                break
        
        if not download_url:
            download_url = f"https://github.com/monarch-initiative/mondo/releases/download/{version}/mondo.obo"
        
        logger.info(f"Downloading Mondo version {version} from {download_url}")
        
        obo_response = requests.get(download_url, timeout=300)
        obo_response.raise_for_status()
        
        local_path = "/tmp/mondo.obo"
        with open(local_path, 'wb') as f:
            f.write(obo_response.content)
        
        logger.info(f"Downloaded mondo.obo to {local_path}")
        
        s3_path = f"s3://cqgc-{env}-app-datalake/raw/landing/mondo/mondo.obo"
        
        subprocess.run(
            ['aws', 's3', 'cp', local_path, s3_path, '--quiet'],
            check=True,
            capture_output=True
        )
        
        logger.info(f"Uploaded to {s3_path}")
        
        return local_path, version
        
    except requests.RequestException as e:
        logger.error(f"Failed to download Mondo terms: {e}")
        raise


@task
def check_version_skip(version: str) -> bool:
    """
    Check if the version has already been processed to skip if up-to-date.
    
    Args:
        version: Mondo version to check
    
    Returns:
        True if should skip, False otherwise
    """
    logger = get_run_logger()
    env = os.environ.get('ENV', 'dev')
    
    version_file = f"s3://cqgc-{env}-app-datalake/public/mondo_terms/.version"
    
    try:
        result = subprocess.run(
            ['aws', 's3', 'ls', version_file],
            capture_output=True,
            text=True
        )
        
        if result.returncode == 0:
            cp_result = subprocess.run(
                ['aws', 's3', 'cp', version_file, '-'],
                capture_output=True,
                text=True
            )
            existing_version = cp_result.stdout.strip()
            
            if existing_version == version:
                logger.info(f"Version {version} already processed, skipping pipeline")
                return True
        
        logger.info(f"Version {version} not yet processed, continuing pipeline")
        return False
        
    except Exception as e:
        logger.warning(f"Version check failed: {e}, continuing pipeline")
        return False


@task
def normalized_mondo_terms(mondo_file: str, version: str, color: str) -> str:
    """
    Normalize Mondo terms using Spark processing.
    
    Args:
        mondo_file: Path to the Mondo OBO file
        version: Mondo version
        color: Environment color
    
    Returns:
        Path to processed data
    """
    logger = get_run_logger()
    env = os.environ.get('ENV', 'dev')
    
    spark_class = "bio.ferlab.HPOMain"
    spark_config = "config-etl-medium"
    k8s_context = "ETL"
    exclude_root = "MONDO:0700096"
    
    logger.info(f"Starting Spark normalization job for Mondo version {version}")
    
    output_path = f"s3a://cqgc-{env}-app-datalake/public/mondo_terms"
    
    spark_cmd = [
        'spark-submit',
        '--class', spark_class,
        '--master', f'k8s://{k8s_context}',
        '--conf', 'spark.executor.instances=3',
        '--conf', 'spark.kubernetes.container.image=spark:latest',
        '/opt/spark/jars/etl-jobs.jar',
        '--input', mondo_file,
        '--output', output_path,
        '--version', version,
        '--exclude-root', exclude_root,
        '--config', spark_config
    ]
    
    result = subprocess.run(spark_cmd, capture_output=True, text=True)
    
    if result.returncode != 0:
        logger.error(f"Spark job failed: {result.stderr}")
        raise RuntimeError(f"Spark normalization job failed: {result.stderr}")
    
    logger.info(f"Spark normalization completed. Output: {output_path}")
    
    return output_path


@task
def index_mondo_terms(processed_data_path: str, version: str) -> str:
    """
    Index normalized Mondo terms to Elasticsearch.
    
    Args:
        processed_data_path: Path to processed Mondo terms
        version: Mondo version
    
    Returns:
        Elasticsearch index name
    """
    logger = get_run_logger()
    env = os.environ.get('ENV', 'dev')
    
    spark_class = "bio.ferlab.clin.etl.es.Indexer"
    spark_config = "config-etl-singleton"
    index_name = "mondo"
    index_type = "mondo_terms"
    config_file = f"config/{env}.conf"
    
    logger.info(f"Starting Elasticsearch indexing for Mondo version {version}")
    
    spark_cmd = [
        'spark-submit',
        '--class', spark_class,
        '--master', 'local[*]',
        '--conf', 'spark.executor.instances=1',
        '/opt/spark/jars/etl-jobs.jar',
        '--input', processed_data_path,
        '--index-name', index_name,
        '--index-type', index_type,
        '--version', version,
        '--config', config_file
    ]
    
    result = subprocess.run(spark_cmd, capture_output=True, text=True)
    
    if result.returncode != 0:
        logger.error(f"Indexing job failed: {result.stderr}")
        raise RuntimeError(f"Elasticsearch indexing job failed: {result.stderr}")
    
    logger.info(f"Elasticsearch indexing completed. Index: {index_name}")
    
    return index_name


@task
def publish_mondo(index_name: str, version: str, color: str) -> str:
    """
    Publish indexed Mondo data.
    
    Args:
        index_name: Elasticsearch index name
        version: Mondo version
        color: Environment color for publishing
    
    Returns:
        Published data reference
    """
    logger = get_run_logger()
    env = os.environ.get('ENV', 'dev')
    
    logger.info(f"Publishing Mondo index '{index_name}' with color '{color}'")
    
    spark_class = "bio.ferlab.clin.etl.Publisher"
    
    spark_cmd = [
        'spark-submit',
        '--class', spark_class,
        '--master', 'local[*]',
        '/opt/spark/jars/etl-jobs.jar',
        '--index', index_name,
        '--version', version,
        '--color', color,
        '--env', env
    ]
    
    result = subprocess.run(spark_cmd, capture_output=True, text=True)
    
    if result.returncode != 0:
        logger.error(f"Publishing job failed: {result.stderr}")
        raise RuntimeError(f"Publishing job failed: {result.stderr}")
    
    published_ref = f"published:{index_name}:{color}:{version}"
    logger.info(f"Published Mondo data: {published_ref}")
    
    return published_ref


@task
def send_slack_notification(published_ref: str, version: str, color: str) -> None:
    """
    Send completion notification to Slack.
    
    Args:
        published_ref: Reference to published data
        version: Mondo version
        color: Environment color
    """
    logger = get_run_logger()
    
    slack_webhook_url = os.environ.get('SLACK_WEBHOOK_URL')
    
    if not slack_webhook_url:
        logger.warning("SLACK_WEBHOOK_URL not set, skipping notification")
        return
    
    message = {
        "text": "Mondo ETL Pipeline Completed Successfully",
        "blocks": [
            {
                "type": "section",
                "text": {
                    "type": "mrkdwn",
                    "text": (
                        f"*Mondo ETL Pipeline Completed*\n"
                        f"• Version: {version}\n"
                        f"• Environment: {color}\n"
                        f"• Published: {published_ref}\n"
                        f"• Timestamp: {datetime.utcnow().isoformat()}"
                    )
                }
            }
        ]
    }
    
    try:
        response = requests.post(
            slack_webhook_url,
            json=message,
            headers={'Content-Type': 'application/json'},
            timeout=10
        )
        response.raise_for_status()
        logger.info("Slack notification sent successfully")
    except requests.RequestException as e:
        logger.error(f"Failed to send Slack notification: {e}")


@flow(name="etl_import_mondo")
def etl_import_mondo(color: str = "blue") -> None:
    """
    ETL pipeline for importing Mondo ontology data.
    
    Downloads Mondo OBO file, normalizes terms using Spark,
    indexes to Elasticsearch, publishes results, and sends notification.
    
    Args:
        color: Environment color indicator (default: 'blue')
    """
    logger = get_run_logger()
    logger.info("Starting Mondo ETL import pipeline")
    
    params = params_validate(color)
    
    mondo_file, version = download_mondo_terms()
    
    should_skip = check_version_skip(version)
    
    if should_skip:
        logger.info(f"Version {version} already processed, pipeline skipped")
        send_slack_notification(f"skipped:{version}", version, params['color'])
        return
    
    processed_path = normalized_mondo_terms(mondo_file, version, params['color'])
    
    index_name = index_mondo_terms(processed_path, version)
    
    published_ref = publish_mondo(index_name, version, params['color'])
    
    send_slack_notification(published_ref, version, params['color'])
    
    logger.info("Mondo ETL import pipeline completed successfully")


if __name__ == '__main__':
    # Note: Schedule type is manual (no automatic scheduling)
    # To create a scheduled deployment, use:
    # prefect deployment build etl_import_mondo.py:etl_import_mondo --cron "0 0 * * *" --apply
    etl_import_mondo(color=os.environ.get('COLOR', 'blue'))