from datetime import datetime
from airflow import DAG
from airflow.operators.docker_operator import DockerOperator
from airflow.operators.python import PythonOperator
from airflow.sensors.filesystem import FileSensor
import os

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'start_date': datetime(2023, 1, 1),
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

with DAG(
    dag_id='multilingual_product_review_analysis_v1',
    default_args=default_args,
    description='Ingest product reviews, detect language, run sentiment analysis, extract features, and save enriched dataset.',
    schedule_interval=None,
    catchup=False,
    tags=['data_science', 'nlp'],
) as dag:

    # Sensor to wait for the input file
    wait_for_reviews = FileSensor(
        task_id='wait_for_reviews',
        filepath='reviews.csv',
        fs_conn_id='fs_default',
        poke_interval=30,
        timeout=600,
        mode='poke',
    )

    # Step 1: load_and_modify_reviews
    load_and_modify_reviews = DockerOperator(
        task_id='load_and_modify_reviews',
        image='<image_for_load_and_modify>',  # Replace with actual image
        command=[
            'python', 'load_and_modify.py',
            '--input_pattern', 'reviews.csv',
            '--output_pattern', 'table_data_2.json',
            '--dataset_id', '2',
            '--date_column', 'submission_date',
            '--table_name', 'JOT_'
        ],
        environment={
            'INPUT_FILE': 'reviews.csv',
            'OUTPUT_FILE': 'table_data_2.json',
        },
        volumes=[
            '/path/to/review-data:/data',  # Mount local directory
        ],
        network_mode='bridge',
        auto_remove=True,
        docker_conn_id='docker_default',
    )

    # Step 2: detect_language
    detect_language = DockerOperator(
        task_id='detect_language',
        image='<image_for_language_detection>',  # Replace with actual image
        command=[
            'python', 'detect_language.py',
            '--input_file', 'table_data_2.json',
            '--output_file', 'lang_detected_2.json',
        ],
        environment={
            'INPUT_FILE': 'table_data_2.json',
            'OUTPUT_FILE': 'lang_detected_2.json',
        },
        volumes=[
            '/path/to/review-data:/data',
        ],
        network_mode='bridge',
        auto_remove=True,
        docker_conn_id='docker_default',
    )

    # Step 3: analyze_sentiment
    analyze_sentiment = DockerOperator(
        task_id='analyze_sentiment',
        image='<image_for_sentiment_analysis>',  # Replace with actual image
        command=[
            'python', 'analyze_sentiment.py',
            '--input_file', 'lang_detected_2.json',
            '--output_file', 'sentiment_analyzed_2.json',
            '--model', 'distilbert-base-uncased-finetuned-sst-2-english',
        ],
        environment={
            'INPUT_FILE': 'lang_detected_2.json',
            'OUTPUT_FILE': 'sentiment_analyzed_2.json',
        },
        volumes=[
            '/path/to/review-data:/data',
        ],
        network_mode='bridge',
        auto_remove=True,
        docker_conn_id='docker_default',
    )

    # Step 4: extract_features
    extract_features = DockerOperator(
        task_id='extract_features',
        image='<image_for_feature_extraction>',  # Replace with actual image
        command=[
            'python', 'extract_features.py',
            '--input_file', 'sentiment_analyzed_2.json',
            '--output_file', 'column_extended_2.json',
        ],
        environment={
            'INPUT_FILE': 'sentiment_analyzed_2.json',
            'OUTPUT_FILE': 'column_extended_2.json',
        },
        volumes=[
            '/path/to/review-data:/data',
        ],
        network_mode='bridge',
        auto_remove=True,
        docker_conn_id='docker_default',
    )

    # Step 5: save_enriched_reviews
    save_enriched_reviews = DockerOperator(
        task_id='save_enriched_reviews',
        image='<image_for_save_enriched>',  # Replace with actual image
        command=[
            'python', 'save_enriched.py',
            '--input_file', 'column_extended_2.json',
            '--output_file', 'enriched_data_2.csv',
        ],
        environment={
            'INPUT_FILE': 'column_extended_2.json',
            'OUTPUT_FILE': 'enriched_data_2.csv',
        },
        volumes=[
            '/path/to/review-data:/data',
        ],
        network_mode='bridge',
        auto_remove=True,
        docker_conn_id='docker_default',
    )

    # Define task dependencies
    wait_for_reviews >> load_and_modify_reviews >> detect_language >> analyze_sentiment >> extract_features >> save_enriched_reviews