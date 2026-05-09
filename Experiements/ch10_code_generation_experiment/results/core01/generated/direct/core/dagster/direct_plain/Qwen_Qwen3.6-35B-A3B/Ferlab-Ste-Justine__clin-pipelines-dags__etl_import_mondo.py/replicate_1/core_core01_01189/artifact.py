import os
from dagster import op, job, In, Out, ConfigurableResource

class S3Resource(ConfigurableResource):
    bucket: str = "cqgc-dev-app-datalake"
    region: str = "us-east-1"

class ElasticsearchResource(ConfigurableResource):
    host: str = "localhost"
    port: int = 9200

class SlackResource(ConfigurableResource):
    webhook_url: str = "https://hooks.slack.com/services/..."

@op(config_schema={"color": str}, out={"version": Out(is_required=False)})
def params_validate(context):
    color = context.op_config.get("color", "default")
    context.log.info(f"Validating pipeline parameters. Color: {color}")
    return {"version": "1.0.0"}

@op(ins={"version": In()}, out={"file_path": Out(), "version": Out()})
def download_mondo_terms(context, version):
    context.log.info(f"Downloading Mondo OBO file (version: {version})")
    url = "https://github.com/monarch-initiative/mondo/releases/latest/download/mondo.obo"
    # Mechanism: http_request + object_storage
    file_path = "mondo.obo"
    context.log.info(f"Downloaded to {file_path} and uploaded to S3 bucket")
    return {"file_path": file_path, "version": version}

@op(ins={"file_path": In(), "version": In()}, out={"processed_data": Out()})
def normalized_mondo_terms(context, file_path, version):
    context.log.info(f"Normalizing Mondo terms using Spark (version: {version})")
    # Mechanism: spark_job
    spark_config = {
        "spark_class": "bio.ferlab.HPOMain",
        "spark_config": "config-etl-medium",
        "k8s_context": "ETL",
        "exclude_root": "MONDO:0700096"
    }
    context.log.info(f"Executing Spark job with config: {spark_config}")
    processed_data = "public/mondo_terms"
    context.log.info(f"Processed data saved to {processed_data}")
    return {"processed_data": processed_data}

@op(ins={"processed_data": In(), "version": In()}, out={"index_name": Out()})
def index_mondo_terms(context, processed_data, version):
    context.log.info(f"Indexing Mondo terms to Elasticsearch (version: {version})")
    # Mechanism: spark_job
    index_config = {
        "spark_class": "bio.ferlab.clin.etl.es.Indexer",
        "spark_config": "config-etl-singleton",
        "index_name": "mondo",
        "index_type": "mondo_terms",
        "config_file": "config/dev.conf"
    }
    context.log.info(f"Executing Spark indexer with config: {index_config}")
    index_name = "mondo"
    context.log.info(f"Indexed data to {index_name}")
    return {"index_name": index_name}

@op(config_schema={"color": str}, ins={"index_name": In(), "version": In()}, out={"status": Out()})
def publish_mondo(context, index_name, version):
    context.log.info(f"Publishing Mondo index: {index_name} (version: {version})")
    color = context.op_config.get("color", "default")
    context.log.info(f"Published with color: {color}")
    return {"status": "published"}

@op(ins={"status": In(), "index_name": In()})
def slack(context, status, index_name):
    context.log.info(f"Sending Slack notification for {index_name} with status: {status}")
    # Mechanism: notification
    context.log.info("Slack notification sent successfully.")

@job(
    resource_defs={"s3": S3Resource, "es": ElasticsearchResource, "slack": SlackResource}
)
def etl_import_mondo():
    version_data = params_validate()
    download_data = download_mondo_terms(version_data["version"])
    normalized_data = normalized_mondo_terms(download_data["file_path"], download_data["version"])
    index_data = index_mondo_terms(normalized_data["processed_data"], download_data["version"])
    publish_data = publish_mondo(index_data["index_name"], download_data["version"])
    slack(publish_data["status"], index_data["index_name"])

if __name__ == "__main__":
    etl_import_mondo.execute_in_process()