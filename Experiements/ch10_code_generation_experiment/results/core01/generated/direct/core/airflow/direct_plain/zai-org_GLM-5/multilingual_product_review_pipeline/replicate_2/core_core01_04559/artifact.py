"""
Multilingual Product Review Analysis Pipeline

This DAG implements a sequential NLP enrichment pipeline for product reviews
with containerized processing stages and file-based handoffs.
"""

from datetime import datetime, timedelta

from airflow import DAG
from airflow.providers.docker.operators.docker import DockerOperator

# Default arguments for all tasks
default_args = {
    'owner': 'data_science',
    'depends_on_past': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

# Define the DAG
with DAG(
    dag_id='multilingual_product_review_pipeline',
    default_args=default_args,
    description='Ingest product reviews, detect language, run sentiment analysis, extract features, and save an enriched review dataset',
    schedule_interval=None,
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=['data_science', 'nlp', 'batch'],
) as dag:

    # Volume mount for file-based data artifacts
    # Maps local review-data directory to container /data path
    volumes = [
        '/var/lib/airflow/review-data:/data:rw',
    ]

    # Task 1: Load and modify reviews
    # Ingests raw review dataset and formats it for processing
    load_and_modify_reviews = DockerOperator(
        task_id='load_and_modify_reviews',
        image='review-processor:latest',
        command=[
            '--input_pattern', 'reviews.csv',
            '--output_pattern', 'table_data_2.json',
            '--dataset_id', '2',
            '--date_column', 'submission_date',
            '--table_name', 'JOT_',
        ],
        volumes=volumes,
        working_dir='/data',
        docker_url='unix://var/run/docker.sock',
        network_mode='bridge',
        auto_remove=True,
    )

    # Task 2: Detect language
    # Detects the language of each review text
    detect_language = DockerOperator(
        task_id='detect_language',
        image='language-detector:latest',
        command=[
            '--input', 'table_data_2.json',
            '--output', 'lang_detected_2.json',
        ],
        volumes=volumes,
        working_dir='/data',
        docker_url='unix://var/run/docker.sock',
        network_mode='bridge',
        auto_remove=True,
    )

    # Task 3: Analyze sentiment
    # Performs sentiment analysis using DistilBERT model
    analyze_sentiment = DockerOperator(
        task_id='analyze_sentiment',
        image='sentiment-analyzer:latest',
        command=[
            '--input', 'lang_detected_2.json',
            '--output', 'sentiment_analyzed_2.json',
            '--model', 'distilbert-base-uncased-finetuned-sst-2-english',
        ],
        volumes=volumes,
        working_dir='/data',
        docker_url='unix://var/run/docker.sock',
        network_mode='bridge',
        auto_remove=True,
    )

    # Task 4: Extract features
    # Extracts additional structured features from analyzed reviews
    extract_features = DockerOperator(
        task_id='extract_features',
        image='feature-extractor:latest',
        command=[
            '--input', 'sentiment_analyzed_2.json',
            '--output', 'column_extended_2.json',
        ],
        volumes=volumes,
        working_dir='/data',
        docker_url='unix://var/run/docker.sock',
        network_mode='bridge',
        auto_remove=True,
    )

    # Task 5: Save enriched reviews
    # Saves the final enriched review dataset to CSV format
    save_enriched_reviews = DockerOperator(
        task_id='save_enriched_reviews',
        image='review-saver:latest',
        command=[
            '--input', 'column_extended_2.json',
            '--output', 'enriched_data_2.csv',
        ],
        volumes=volumes,
        working_dir='/data',
        docker_url='unix://var/run/docker.sock',
        network_mode='bridge',
        auto_remove=True,
    )

    # Define task dependencies (linear topology)
    load_and_modify_reviews >> detect_language >> analyze_sentiment >> extract_features >> save_enriched_reviews