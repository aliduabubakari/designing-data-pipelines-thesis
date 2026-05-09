"""
Multilingual Product Review Analysis Pipeline

This DAG implements a sequential NLP enrichment pipeline for processing
product reviews through language detection, sentiment analysis, and
feature extraction stages using containerized processing.
"""

from datetime import datetime, timedelta
from airflow import DAG
from airflow.providers.docker.operators.docker import DockerOperator

# Default arguments for all tasks
default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

# Local filesystem path for review data
# Adjust this path to match your environment
REVIEW_DATA_PATH = '/opt/airflow/data/review-data'

with DAG(
    dag_id='multilingual_product_review_pipeline',
    default_args=default_args,
    description='Ingest product reviews, detect language, run sentiment analysis, extract features, and save an enriched review dataset.',
    schedule_interval=None,
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=['data_science', 'nlp', 'batch'],
) as dag:

    # Task 1: Load and modify reviews
    # Ingests raw review CSV and formats to JSON
    load_and_modify_reviews = DockerOperator(
        task_id='load_and_modify_reviews',
        image='nlp-review/load-modify:latest',
        command=[
            '--input_pattern', 'reviews.csv',
            '--output_pattern', 'table_data_2.json',
            '--dataset_id', '2',
            '--date_column', 'submission_date',
            '--table_name', 'JOT_',
        ],
        volumes=[f'{REVIEW_DATA_PATH}:/data'],
        working_dir='/data',
        docker_url='unix://var/run/docker.sock',
        network_mode='bridge',
        auto_remove=True,
        mount_tmp_dir=False,
    )

    # Task 2: Detect language
    # Identifies the language of each review text
    detect_language = DockerOperator(
        task_id='detect_language',
        image='nlp-review/detect-language:latest',
        command=[
            '--input', 'table_data_2.json',
            '--output', 'lang_detected_2.json',
        ],
        volumes=[f'{REVIEW_DATA_PATH}:/data'],
        working_dir='/data',
        docker_url='unix://var/run/docker.sock',
        network_mode='bridge',
        auto_remove=True,
        mount_tmp_dir=False,
    )

    # Task 3: Analyze sentiment
    # Performs sentiment analysis using DistilBERT model
    analyze_sentiment = DockerOperator(
        task_id='analyze_sentiment',
        image='nlp-review/analyze-sentiment:latest',
        command=[
            '--input', 'lang_detected_2.json',
            '--output', 'sentiment_analyzed_2.json',
            '--model', 'distilbert-base-uncased-finetuned-sst-2-english',
        ],
        volumes=[f'{REVIEW_DATA_PATH}:/data'],
        working_dir='/data',
        docker_url='unix://var/run/docker.sock',
        network_mode='bridge',
        auto_remove=True,
        mount_tmp_dir=False,
    )

    # Task 4: Extract features
    # Extracts additional structured features from analyzed reviews
    extract_features = DockerOperator(
        task_id='extract_features',
        image='nlp-review/extract-features:latest',
        command=[
            '--input', 'sentiment_analyzed_2.json',
            '--output', 'column_extended_2.json',
        ],
        volumes=[f'{REVIEW_DATA_PATH}:/data'],
        working_dir='/data',
        docker_url='unix://var/run/docker.sock',
        network_mode='bridge',
        auto_remove=True,
        mount_tmp_dir=False,
    )

    # Task 5: Save enriched reviews
    # Saves the final enriched dataset to CSV format
    save_enriched_reviews = DockerOperator(
        task_id='save_enriched_reviews',
        image='nlp-review/save-enriched:latest',
        command=[
            '--input', 'column_extended_2.json',
            '--output', 'enriched_data_2.csv',
        ],
        volumes=[f'{REVIEW_DATA_PATH}:/data'],
        working_dir='/data',
        docker_url='unix://var/run/docker.sock',
        network_mode='bridge',
        auto_remove=True,
        mount_tmp_dir=False,
    )

    # Define linear dependencies
    load_and_modify_reviews >> detect_language >> analyze_sentiment >> extract_features >> save_enriched_reviews