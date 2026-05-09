from datetime import datetime
from airflow import DAG
from airflow.operators.docker_operator import DockerOperator
from airflow.operators.python import PythonOperator
from airflow.sensors.filesystem import FileSensor
from airflow.utils.dates import days_ago

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

with DAG(
    dag_id='multilingual_product_review_analysis_v1',
    default_args=default_args,
    description='Ingest product reviews, detect language, run sentiment analysis, extract features, and save enriched dataset.',
    schedule_interval=None,
    start_date=days_ago(1),
    catchup=False,
    tags=['data_science', 'nlp', 'batch'],
) as dag:

    # Sensor for initial input file
    wait_for_reviews = FileSensor(
        task_id='wait_for_reviews',
        filepath='reviews.csv',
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
        environment={},
        volumes=['/path/to/review-data:/data'],  # Adjust mount path
        network_mode='bridge',
        auto_remove=True,
        retries=1,
    )

    # Step 2: detect_language
    detect_language = DockerOperator(
        task_id='detect_language',
        image='<image_for_language_detection>',  # Replace with actual image
        command=[
            'python', 'detect_language.py',
            '--input', 'table_data_2.json',
            '--output', 'lang_detected_2.json'
        ],
        environment={},
        volumes=['/path/to/review-data:/data'],
        network_mode='bridge',
        auto_remove=True,
        retries=1,
    )

    # Step 3: analyze_sentiment
    analyze_sentiment = DockerOperator(
        task_id='analyze_sentiment',
        image='<image_for_sentiment_analysis>',  # Replace with actual image
        command=[
            'python', 'analyze_sentiment.py',
            '--input', 'lang_detected_2.json',
            '--output', 'sentiment_analyzed_2.json',
            '--model', 'distilbert-base-uncased-finetuned-sst-2-english'
        ],
        environment={},
        volumes=['/path/to/review-data:/data'],
        network_mode='bridge',
        auto_remove=True,
        retries=1,
    )

    # Step 4: extract_features
    extract_features = DockerOperator(
        task_id='extract_features',
        image='<image_for_feature_extraction>',  # Replace with actual image
        command=[
            'python', 'extract_features.py',
            '--input', 'sentiment_analyzed_2.json',
            '--output', 'column_extended_2.json'
        ],
        environment={},
        volumes=['/path/to/review-data:/data'],
        network_mode='bridge',
        auto_remove=True,
        retries=1,
    )

    # Step 5: save_enriched_reviews
    save_enriched_reviews = DockerOperator(
        task_id='save_enriched_reviews',
        image='<image_for_save_enriched>',  # Replace with actual image
        command=[
            'python', 'save_enriched.py',
            '--input', 'column_extended_2.json',
            '--output', 'enriched_data_2.csv'
        ],
        environment={},
        volumes=['/path/to/review-data:/data'],
        network_mode='bridge',
        auto_remove=True,
        retries=1,
    )

    # Define task dependencies
    wait_for_reviews >> load_and_modify_reviews >> detect_language >> analyze_sentiment >> extract_features >> save_enriched_reviews