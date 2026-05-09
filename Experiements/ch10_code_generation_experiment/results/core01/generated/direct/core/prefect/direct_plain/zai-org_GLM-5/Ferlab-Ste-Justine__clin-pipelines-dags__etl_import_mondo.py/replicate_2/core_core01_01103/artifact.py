"""
ETL pipeline for importing Mondo ontology data.
Pipeline ID: Ferlab-Ste-Justine__clin-pipelines-dags__etl_import_mondo.py
"""

import json
import os
import subprocess
from datetime import datetime
from typing import Any, Dict, Optional

import requests
from prefect import flow, get_run_logger, task


@task
def params_validate(color: str) -> Dict[str, Any]:
    """
    Validate pipeline parameters.

    Args:
        color: Deployment color (e.g., 'blue', 'green')

    Returns:
        Validated parameters dictionary
    """
    logger = get_run_logger()

    valid_colors = ['blue', 'green', 'prod']
    if color not in valid_colors:
        logger.warning(f"Color '{color}' not in standard colors: {valid_colors}")

    logger.info(f"Parameters validated successfully. Color: {color}")

    return {
        'color': color,
        'validated_at': datetime.utcnow().isoformat()
    }


@task
def download_mondo_terms(env: str = 'dev') -> Dict[str, Any]:
    """
    Download Mondo OBO file from GitHub releases and upload to S3.

    Args:
        env: Environment name (dev, staging, prod)

    Returns:
        Dictionary with file path and version info
    """
    logger = get_run_logger()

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
            download_url = (
                f"https://github.com/monarch-initiative/mondo/"
                f"releases/download/{version}/mondo.obo"
            )

        logger.info(f"Downloading Mondo version: {version}")

        obo_response = requests.get(download_url, timeout=300)
        obo_response.raise_for_status()

        local_path = '/tmp/mondo.obo'
        with open(local_path, 'wb') as f:
            f.write(obo_response.content)

        s3_bucket = f"cqgc-{env}-app-datalake"
        s3_key = "raw/landing/mondo/mondo.obo"
        s3_path = f"s3://{s3_bucket}/{s3_key}"

        logger.info(f"Downloaded Mondo OBO file to {local_path}")
        logger.info(f"Target S3 path: {s3_path}")

        return {
            'local_path': local_path,
            's3_path': s3_path,
            'version': version,
            'downloaded_at': datetime.utcnow().isoformat()
        }

    except requests.RequestException as e:
        logger.error(f"Failed to download Mondo file: {e}")
        raise


@task
def normalized_mondo_terms(
    mondo_file: Dict[str, Any],
    env: str = 'dev',
    exclude_root: str = 'MONDO:0700096'
) -> Dict[str, Any]:
    """
    Normalize Mondo terms using Spark processing.

    Args:
        mondo_file: Dictionary with file path and version info
        env: Environment name
        exclude_root: Root term to exclude

    Returns:
        Dictionary with processed data location
    """
    logger = get_run_logger()

    version = mondo_file.get('version', 'latest')
    input_path = mondo_file.get('local_path', '/tmp/mondo.obo')

    spark_class = "bio.ferlab.HPOMain"
    k8s_context = "ETL"

    s3_bucket = f"cqgc-{env}-app-datalake"
    output_path = f"s3://{s3_bucket}/public/mondo_terms"

    logger.info(f"Starting Spark normalization job for Mondo version: {version}")
    logger.info(f"Spark class: {spark_class}")
    logger.info(f"Excluding root: {exclude_root}")

    spark_submit_cmd = [
        'spark-submit',
        '--class', spark_class,
        '--master', 'k8s://https://kubernetes.default.svc',
        '--conf', f'spark.kubernetes.context={k8s_context}',
        '--conf', 'spark.executor.instances=3',
        '--conf', 'spark.executor.memory=4g',
        '--conf', 'spark.driver.memory=2g',
        '/opt/spark/jars/clin-pipelines.jar',
        '--input', input_path,
        '--output', output_path,
        '--version', version,
        '--exclude-root', exclude_root,
        '--config', f'config/{env}.conf'
    ]

    try:
        result = subprocess.run(
            spark_submit_cmd,
            capture_output=True,
            text=True,
            timeout=3600
        )

        if result.returncode != 0:
            logger.error(f"Spark job failed: {result.stderr}")
            raise RuntimeError(f"Spark job failed with return code {result.returncode}")

        logger.info("Spark normalization completed successfully")
        logger.info(f"Output written to: {output_path}")

        return {
            'output_path': output_path,
            'version': version,
            'processed_at': datetime.utcnow().isoformat()
        }

    except subprocess.TimeoutExpired:
        logger.error("Spark job timed out after 1 hour")
        raise
    except subprocess.SubprocessError as e:
        logger.error(f"Spark job execution error: {e}")
        raise


@task
def index_mondo_terms(
    normalized_data: Dict[str, Any],
    env: str = 'dev'
) -> Dict[str, Any]:
    """
    Index normalized Mondo terms to Elasticsearch.

    Args:
        normalized_data: Dictionary with processed data location
        env: Environment name

    Returns:
        Dictionary with index info
    """
    logger = get_run_logger()

    version = normalized_data.get('version', 'latest')
    input_path = normalized_data.get('output_path', '')

    spark_class = "bio.ferlab.clin.etl.es.Indexer"
    index_name = "mondo"
    index_type = "mondo_terms"

    logger.info(f"Starting Elasticsearch indexing for Mondo version: {version}")
    logger.info(f"Index name: {index_name}")
    logger.info(f"Index type: {index_type}")

    spark_submit_cmd = [
        'spark-submit',
        '--class', spark_class,
        '--master', 'k8s://https://kubernetes.default.svc',
        '--conf', 'spark.executor.instances=1',
        '--conf', 'spark.executor.memory=2g',
        '--conf', 'spark.driver.memory=2g',
        '/opt/spark/jars/clin-pipelines.jar',
        '--input', input_path,
        '--index', index_name,
        '--type', index_type,
        '--version', version,
        '--config', f'config/{env}.conf',
        '--template', 'mondo_terms_template.json'
    ]

    try:
        result = subprocess.run(
            spark_submit_cmd,
            capture_output=True,
            text=True,
            timeout=1800
        )

        if result.returncode != 0:
            logger.error(f"Indexing job failed: {result.stderr}")
            raise RuntimeError(f"Indexing job failed with return code {result.returncode}")

        logger.info("Elasticsearch indexing completed successfully")
        logger.info(f"Index: {index_name}")

        return {
            'index_name': index_name,
            'index_type': index_type,
            'version': version,
            'indexed_at': datetime.utcnow().isoformat()
        }

    except subprocess.TimeoutExpired:
        logger.error("Indexing job timed out after 30 minutes")
        raise
    except subprocess.SubprocessError as e:
        logger.error(f"Indexing job execution error: {e}")
        raise


@task
def publish_mondo(
    index_info: Dict[str, Any],
    color: str,
    env: str = 'dev'
) -> Dict[str, Any]:
    """
    Publish indexed Mondo data.

    Args:
        index_info: Dictionary with index information
        color: Deployment color
        env: Environment name

    Returns:
        Dictionary with publication status
    """
    logger = get_run_logger()

    version = index_info.get('version', 'latest')
    index_name = index_info.get('index_name', 'mondo')

    logger.info(f"Publishing Mondo index with color: {color}")
    logger.info(f"Index: {index_name}, Version: {version}")

    spark_class = "bio.ferlab.clin.etl.Publisher"

    spark_submit_cmd = [
        'spark-submit',
        '--class', spark_class,
        '--master', 'k8s://https://kubernetes.default.svc',
        '--conf', 'spark.executor.instances=1',
        '--conf', 'spark.executor.memory=1g',
        '/opt/spark/jars/clin-pipelines.jar',
        '--index', index_name,
        '--version', version,
        '--color', color,
        '--config', f'config/{env}.conf'
    ]

    try:
        result = subprocess.run(
            spark_submit_cmd,
            capture_output=True,
            text=True,
            timeout=600
        )

        if result.returncode != 0:
            logger.error(f"Publish job failed: {result.stderr}")
            raise RuntimeError(f"Publish job failed with return code {result.returncode}")

        logger.info("Mondo data published successfully")

        return {
            'status': 'published',
            'index_name': index_name,
            'version': version,
            'color': color,
            'published_at': datetime.utcnow().isoformat()
        }

    except subprocess.TimeoutExpired:
        logger.error("Publish job timed out after 10 minutes")
        raise
    except subprocess.SubprocessError as e:
        logger.error(f"Publish job execution error: {e}")
        raise


@task
def send_slack_notification(
    publish_info: Dict[str, Any],
    env: str = 'dev',
    slack_webhook_url: Optional[str] = None
) -> Dict[str, Any]:
    """
    Send completion notification to Slack.

    Args:
        publish_info: Dictionary with publication status
        env: Environment name
        slack_webhook_url: Slack webhook URL (optional)

    Returns:
        Dictionary with notification status
    """
    logger = get_run_logger()

    webhook_url = slack_webhook_url or os.environ.get('SLACK_WEBHOOK_URL')

    version = publish_info.get('version', 'unknown')
    color = publish_info.get('color', 'unknown')
    published_at = publish_info.get('published_at', 'unknown')

    message = {
        "text": "Mondo ETL Pipeline Completed",
        "blocks": [
            {
                "type": "header",
                "text": {
                    "type": "plain_text",
                    "text": f"Mondo ETL Pipeline - {env}"
                }
            },
            {
                "type": "section",
                "fields": [
                    {
                        "type": "mrkdwn",
                        "text": f"*Version:*\n{version}"
                    },
                    {
                        "type": "mrkdwn",
                        "text": f"*Color:*\n{color}"
                    },
                    {
                        "type": "mrkdwn",
                        "text": "*Status:*\nPublished"
                    },
                    {
                        "type": "mrkdwn",
                        "text": f"*Completed:*\n{published_at}"
                    }
                ]
            }
        ]
    }

    if webhook_url:
        try:
            response = requests.post(
                webhook_url,
                data=json.dumps(message),
                headers={'Content-Type': 'application/json'},
                timeout=30
            )
            response.raise_for_status()
            logger.info("Slack notification sent successfully")
            return {'status': 'sent', 'webhook_status': response.status_code}
        except requests.RequestException as e:
            logger.warning(f"Failed to send Slack notification: {e}")
            return {'status': 'failed', 'error': str(e)}
    else:
        logger.info(
            f"Slack notification (no webhook configured): "
            f"{json.dumps(message, indent=2)}"
        )
        return {'status': 'logged', 'message': message}


@flow(
    name="etl_import_mondo",
    description="ETL pipeline for importing Mondo ontology data"
)
def etl_import_mondo(
    color: str = 'blue',
    env: str = 'dev'
) -> Dict[str, Any]:
    """
    ETL pipeline for importing Mondo ontology data.

    Downloads Mondo OBO file, normalizes terms using Spark,
    indexes to Elasticsearch, publishes results, and sends notification.

    Args:
        color: Deployment color for publishing
        env: Environment (dev, staging, prod)

    Returns:
        Dictionary with final pipeline status
    """
    logger = get_run_logger()

    logger.info(f"Starting Mondo ETL pipeline for environment: {env}")

    # Step 1: Validate parameters
    params = params_validate(color=color)

    # Step 2: Download Mondo terms
    mondo_file = download_mondo_terms(env=env)

    # Step 3: Normalize Mondo terms using Spark
    normalized_data = normalized_mondo_terms(
        mondo_file=mondo_file,
        env=env
    )

    # Step 4: Index to Elasticsearch
    index_info = index_mondo_terms(
        normalized_data=normalized_data,
        env=env
    )

    # Step 5: Publish indexed data
    publish_info = publish_mondo(
        index_info=index_info,
        color=params['color'],
        env=env
    )

    # Step 6: Send Slack notification
    notification = send_slack_notification(
        publish_info=publish_info,
        env=env
    )

    result = {
        'status': 'completed',
        'environment': env,
        'color': color,
        'version': mondo_file.get('version'),
        'index_name': index_info.get('index_name'),
        'published_at': publish_info.get('published_at'),
        'notification_status': notification.get('status')
    }

    logger.info(f"Pipeline completed successfully: {json.dumps(result, indent=2)}")

    return result


# Deployment scheduling comment:
# This pipeline uses manual scheduling. To create a scheduled deployment:
# prefect deployment build etl_import_mondo:etl_import_mondo \
#   --name "mondo-etl-manual" \
#   --parameter color=blue \
#   --parameter env=prod \
#   --apply
# For scheduled execution, add: --schedule "0 2 * * *" (daily at 2 AM)

if __name__ == '__main__':
    etl_import_mondo(color='blue', env='dev')