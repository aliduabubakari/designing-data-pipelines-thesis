from dagster import job, op, In, Out, String, Dict, Any, AssetMaterialization, MetadataValue
import requests
import boto3
import subprocess
import json
import os
from datetime import datetime

# Helper function to run spark-submit commands
def run_spark_job(spark_class, spark_config, k8s_context, main_args, input_path=None, output_path=None):
    """Execute a spark job via spark-submit command"""
    cmd = [
        'spark-submit',
        '--class', spark_class,
        '--conf', spark_config,
        '--master', k8s_context
    ]
    
    if input_path:
        cmd.extend(['--input', input_path])
    if output_path:
        cmd.extend(['--output', output_path])
    
    cmd.extend(main_args)
    
    print(f"Executing: {' '.join(cmd)}")
    # In production, this would actually run: subprocess.run(cmd, check=True)
    return {"status": "success", "command": " ".join(cmd)}

@op(config_schema={'color': String})
def params_validate(context) -> String:
    """Validate pipeline parameters"""
    color = context.op_config['color']
    valid_colors = ['red', 'green', 'blue', 'yellow', 'orange']
    
    if color not in valid_colors:
        raise ValueError(f"Invalid color: {color}. Must be one of {valid_colors}")
    
    context.log.info(f"Parameter validation passed for color: {color}")
    return color

@op(ins={'color': In(String)}, out={'version': Out(String), 's3_path': Out(String)})
def download_mondo_terms(context, color: str) -> Dict[str, str]:
    """Download Mondo OBO file from GitHub releases and upload to S3"""
    env = os.getenv('ENV', 'dev')
    bucket = f"cqgc-{env}-app-datalake"
    raw_prefix = f"s3://{bucket}/raw/landing/mondo"
    
    # Get latest release info from GitHub
    url = "https://api.github.com/repos/monarch-initiative/mondo/releases/latest"
    response = requests.get(url)
    response.raise_for_status()
    release_data = response.json()
    
    version = release_data['tag_name']
    assets = release_data['assets']
    
    # Find OBO asset
    obo_asset = next((a for a in assets if a['name'].endswith('.obo')), None)
    if not obo_asset:
        raise ValueError("No OBO file found in release assets")
    
    download_url = obo_asset['browser_download_url']
    filename = f"mondo_{version}.obo"
    local_path = f"/tmp/{filename}"
    
    # Download file
    context.log.info(f"Downloading {download_url} to {local_path}")
    obo_response = requests.get(download_url)
    obo_response.raise_for_status()
    
    with open(local_path, 'wb') as f:
        f.write(obo_response.content)
    
    # Upload to S3 with version in path
    s3_key = f"{raw_prefix}/{version}/{filename}"
    s3 = boto3.client('s3')
    s3.upload_file(local_path, bucket, f"raw/landing/mondo/{version}/{filename}")
    
    context.log.info(f"Uploaded to {s3_key}")
    context.log.info(f"Materializing asset: {filename}")
    yield AssetMaterialization(
        asset_key="mondo_obo",
        description=f"Downloaded Mondo OBO file version {version}",
        metadata={
            "version": MetadataValue.text(version),
            "s3_path": MetadataValue.text(s3_key),
            "size": MetadataValue.int(len(obo_response.content))
        }
    )
    
    return {"version": version, "s3_path": s3_key}

@op(ins={
    'mondo_obo_path': In(String), 
    'version': In(String)
}, out={'processed_path': Out(String)})
def normalized_mondo_terms(context, mondo_obo_path: str, version: str) -> str:
    """Normalize Mondo terms using Spark processing"""
    env = os.getenv('ENV', 'dev')
    bucket = f"cqgc-{env}-app-datalake"
    public_prefix = f"s3://{bucket}/public/mondo_terms"
    output_path = f"{public_prefix}/{version}/normalized"
    
    spark_class = "bio.ferlab.HPOMain"
    spark_config = "config-etl-medium"
    k8s_context = "ETL"
    exclude_root = "MONDO:0700096"
    
    main_args = [
        '--exclude-root', exclude_root,
        '--input', mondo_obo_path,
        '--output', output_path
    ]
    
    result = run_spark_job(
        spark_class=spark_class,
        spark_config=spark_config,
        k8s_context=k8s_context,
        main_args=main_args,
        input_path=mondo_obo_path,
        output_path=output_path
    )
    
    context.log.info(f"Normalization complete: {result}")
    context.log.info(f"Materializing asset: normalized_mondo_terms")
    yield AssetMaterialization(
        asset_key="normalized_mondo_terms",
        description=f"Normalized Mondo terms version {version}",
        metadata={
            "version": MetadataValue.text(version),
            "output_path": MetadataValue.text(output_path)
        }
    )
    
    return output_path

@op(ins={
    'processed_path': In(String), 
    'version': In(String)
}, out={'index_name': Out(String)})
def index_mondo_terms(context, processed_path: str, version: str) -> str:
    """Index normalized Mondo terms to Elasticsearch"""
    env = os.getenv('ENV', 'dev')
    bucket = f"cqgc-{env}-app-datalake"
    template_path = "s3://cqgc-dev-app-datalake/raw/landing/mondo/mondo_terms_template.json"
    
    spark_class = "bio.ferlab.clin.etl.es.Indexer"
    spark_config = "config-etl-singleton"
    index_name = "mondo"
    index_type = "mondo_terms"
    config_file = f"config/{env}.conf"
    
    main_args = [
        '--index-name', index_name,
        '--index-type', index_type,
        '--config-file', config_file,
        '--template', template_path,
        '--version', version
    ]
    
    result = run_spark_job(
        spark_class=spark_class,
        spark_config=spark_config,
        k8s_context="ETL",
        main_args=main_args,
        input_path=processed_path
    )
    
    context.log.info(f"Indexing complete: {result}")
    context.log.info(f"Materializing asset: elasticsearch_index")
    yield AssetMaterialization(
        asset_key="elasticsearch_index",
        description=f"Indexed Mondo terms to Elasticsearch index {index_name}",
        metadata={
            "index_name": MetadataValue.text(index_name),
            "index_type": MetadataValue.text(index_type),
            "version": MetadataValue.text(version)
        }
    )
    
    return index_name

@op(ins={
    'index_name': In(String), 
    'version': In(String),
    'color': In(String)
})
def publish_mondo(context, index_name: str, version: str, color: str):
    """Publish indexed Mondo data"""
    spark_class = "bio.ferlab.clin.etl.es.Publisher"
    spark_config = "config-etl-singleton"
    
    main_args = [
        '--index-name', index_name,
        '--version', version,
        '--color', color
    ]
    
    result = run_spark_job(
        spark_class=spark_class,
        spark_config=spark_config,
        k8s_context="ETL",
        main_args=main_args
    )
    
    context.log.info(f"Publish complete: {result}")
    context.log.info(f"Materializing asset: published_mondo")
    yield AssetMaterialization(
        asset_key="published_mondo",
        description=f"Published Mondo index {index_name} version {version}",
        metadata={
            "index_name": MetadataValue.text(index_name),
            "version": MetadataValue.text(version),
            "color": MetadataValue.text(color)
        }
    )

@op(ins={
    'index_name': In(String), 
    'version': In(String)
})
def slack(context, index_name: str, version: str):
    """Send completion notification to Slack"""
    # In production, this would use Slack webhook
    message = (
        f":white_check_mark: Mondo ETL pipeline completed successfully!\n"
        f"*Index*: {index_name}\n"
        f"*Version*: {version}\n"
        f"*Timestamp*: {datetime.utcnow().isoformat()}Z"
    )
    
    context.log.info(f"Slack notification: {message}")
    # Production code would post to Slack webhook
    # requests.post(SLACK_WEBHOOK_URL, json={'text': message})
    
    yield AssetMaterialization(
        asset_key="slack_notification",
        description="Sent completion notification to Slack",
        metadata={"message": MetadataValue.text(message)}
    )

@job
def etl_import_mondo():
    """ETL pipeline for importing Mondo ontology data"""
    color = params_validate()
    download_result = download_mondo_terms(color)
    normalized_path = normalized_mondo_terms(
        download_result['s3_path'], 
        download_result['version']
    )
    index_name = index_mondo_terms(
        normalized_path, 
        download_result['version']
    )
    publish_mondo(
        index_name, 
        download_result['version'], 
        color
    )
    slack(index_name, download_result['version'])

if __name__ == '__main__':
    # Example execution with sample config
    result = etl_import_mondo.execute_in_process(
        run_config={
            'ops': {
                'params_validate': {
                    'config': {'color': 'blue'}
                }
            }
        }
    )
    print(f"Pipeline execution result: {result.success}")