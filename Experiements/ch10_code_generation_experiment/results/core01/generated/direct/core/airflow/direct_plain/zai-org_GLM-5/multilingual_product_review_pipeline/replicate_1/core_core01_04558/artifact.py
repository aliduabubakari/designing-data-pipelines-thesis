"""
Multilingual Product Review Analysis Pipeline

Pipeline ID: multilingual_product_review_pipeline
Name: multilingual_product_review_analysis_v1
Purpose: Ingest product reviews, detect language, run sentiment analysis,
         extract features, and save an enriched review dataset.
Execution model: batch
Topology pattern: linear
Business domain: data_science
"""

from datetime import datetime, timedelta

from airflow import DAG
from airflow.providers.docker.operators.docker import DockerOperator

# Default arguments for all tasks
default_args = {
    'owner': 'data_science',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

# Data directory for file-based handoffs (local review-data directory)
DATA_DIR = '/opt/airflow/review-data'

# Docker socket URL
DOCKER_URL = 'unix://var/run/docker.sock'

with DAG(
    dag_id='multilingual_product_review_pipeline',
    default_args=default_args,
    description='Multilingual Product Review Analysis - NLP enrichment pipeline with containerized processing stages',
    schedule_interval=None,
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=['data_science', 'nlp', 'reviews', 'batch'],
) as dag:

    # Task 1: Load and modify reviews
    # Ingests and formats the raw review dataset
    load_and_modify_reviews = DockerOperator(
        task_id='load_and_modify_reviews',
        image='review-processor:latest',
        api_version='auto',
        command=[
            '--input_pattern', 'reviews.csv',
            '--output_pattern', 'table_data_2.json',
            '--dataset_id', '2',
            '--date_column', 'submission_date',
            '--table_name', 'JOT_',
        ],
        volumes=[f'{DATA_DIR}:/data'],
        working_dir='/data',
        docker_url=DOCKER_URL,
        network_mode='bridge',
        auto_remove=True,
        do_xcom_push=False,
    )

    # Task 2: Detect language
    # Detects the language of each review
    detect_language = DockerOperator(
        task_id='detect_language',
        image='language-detector:latest',
        api_version='auto',
        command=[
            '--input', 'table_data_2.json',
            '--output', 'lang_detected_2.json',
        ],
        volumes=[f'{DATA_DIR}:/data'],
        working_dir='/data',
        docker_url=DOCKER_URL,
        network_mode='bridge',
        auto_remove=True,
        do_xcom_push=False,
    )

    # Task 3: Analyze sentiment
    # Performs sentiment analysis over the review text
    analyze_sentiment = DockerOperator(
        task_id='analyze_sentiment',
        image='sentiment-analyzer:latest',
        api_version='auto',
        command=[
            '--input', 'lang_detected_2.json',
            '--output', 'sentiment_analyzed_2.json',
            '--model', 'distilbert-base-uncased-finetuned-sst-2-english',
        ],
        volumes=[f'{DATA_DIR}:/data'],
        working_dir='/data',
        docker_url=DOCKER_URL,
        network_mode='bridge',
        auto_remove=True,
        do_xcom_push=False,
    )

    # Task 4: Extract features
    # Extracts additional structured features from the analyzed reviews
    extract_features = DockerOperator(
        task_id='extract_features',
        image='feature-extractor:latest',
        api_version='auto',
        command=[
            '--input', 'sentiment_analyzed_2.json',
            '--output', 'column_extended_2.json',
        ],
        volumes=[f'{DATA_DIR}:/data'],
        working_dir='/data',
        docker_url=DOCKER_URL,
        network_mode='bridge',
        auto_remove=True,
        do_xcom_push=False,
    )

    # Task 5: Save enriched reviews
    # Saves the final enriched review dataset
    save_enriched_reviews = DockerOperator(
        task_id='save_enriched_reviews',
        image='review-processor:latest',
        api_version='auto',
        command=[
            '--input', 'column_extended_2.json',
            '--output', 'enriched_data_2.csv',
        ],
        volumes=[f'{DATA_DIR}:/data'],
        working_dir='/data',
        docker_url=DOCKER_URL,
        network_mode='bridge',
        auto_remove=True,
        do_xcom_push=False,
    )

    # Define task dependencies (linear topology)
    # load_and_modify_reviews -> detect_language -> analyze_sentiment -> extract_features -> save_enriched_reviews
    load_and_modify_reviews >> detect_language >> analyze_sentiment >> extract_features >> save_enriched_reviews