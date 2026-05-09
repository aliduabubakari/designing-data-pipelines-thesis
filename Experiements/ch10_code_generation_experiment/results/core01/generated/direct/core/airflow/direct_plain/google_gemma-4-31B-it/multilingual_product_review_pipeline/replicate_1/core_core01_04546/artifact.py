from datetime import datetime, timedelta
from airflow import DAG
from airflow.providers.docker.operators.docker import DockerOperator

# Default arguments for the DAG
default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'start_date': datetime(2023, 1, 1),
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

# DAG Definition
with DAG(
    dag_id='multilingual_product_review_pipeline',
    name='multilingual_product_review_analysis_v1',
    default_args=default_args,
    description='Ingest product reviews, detect language, run sentiment analysis, extract features, and save enriched dataset',
    schedule_interval=None,
    catchup=False,
    tags=['data_science', 'nlp'],
) as dag:

    # Common Docker configuration
    # Note: Image names are placeholders as they were not provided in the pipeline description
    DOCKER_NETWORK_MODE = 'bridge'
    MOUNT_PATH = '/opt/airflow/review-data'

    load_and_modify_reviews = DockerOperator(
        task_id='load_and_modify_reviews',
        image='nlp-pipeline/load-modify:latest',
        command='python process.py --input_pattern reviews.csv --output_pattern table_data_2.json --dataset_id 2 --date_column submission_date --table_name JOT_',
        mounts=[{'source': '/absolute/path/to/review-data', 'target': MOUNT_PATH, 'type': 'bind'}],
        network_mode=DOCKER_NETWORK_MODE,
        auto_remove=True,
    )

    detect_language = DockerOperator(
        task_id='detect_language',
        image='nlp-pipeline/detect-lang:latest',
        command=f'python process.py --input {MOUNT_PATH}/table_data_2.json --output {MOUNT_PATH}/lang_detected_2.json',
        mounts=[{'source': '/absolute/path/to/review-data', 'target': MOUNT_PATH, 'type': 'bind'}],
        network_mode=DOCKER_NETWORK_MODE,
        auto_remove=True,
    )

    analyze_sentiment = DockerOperator(
        task_id='analyze_sentiment',
        image='nlp-pipeline/sentiment-analysis:latest',
        command=f'python process.py --input {MOUNT_PATH}/lang_detected_2.json --output {MOUNT_PATH}/sentiment_analyzed_2.json --model distilbert-base-uncased-finetuned-sst-2-english',
        mounts=[{'source': '/absolute/path/to/review-data', 'target': MOUNT_PATH, 'type': 'bind'}],
        network_mode=DOCKER_NETWORK_MODE,
        auto_remove=True,
    )

    extract_features = DockerOperator(
        task_id='extract_features',
        image='nlp-pipeline/feature-extraction:latest',
        command=f'python process.py --input {MOUNT_PATH}/sentiment_analyzed_2.json --output {MOUNT_PATH}/column_extended_2.json',
        mounts=[{'source': '/absolute/path/to/review-data', 'target': MOUNT_PATH, 'type': 'bind'}],
        network_mode=DOCKER_NETWORK_MODE,
        auto_remove=True,
    )

    save_enriched_reviews = DockerOperator(
        task_id='save_enriched_reviews',
        image='nlp-pipeline/save-data:latest',
        command=f'python process.py --input {MOUNT_PATH}/column_extended_2.json --output {MOUNT_PATH}/enriched_data_2.csv',
        mounts=[{'source': '/absolute/path/to/review-data', 'target': MOUNT_PATH, 'type': 'bind'}],
        network_mode=DOCKER_NETWORK_MODE,
        auto_remove=True,
    )

    # Linear Topology
    load_and_modify_reviews >> detect_language >> analyze_sentiment >> extract_features >> save_enriched_reviews