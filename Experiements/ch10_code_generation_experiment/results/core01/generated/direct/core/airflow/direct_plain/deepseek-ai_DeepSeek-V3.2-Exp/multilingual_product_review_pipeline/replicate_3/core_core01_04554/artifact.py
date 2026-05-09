from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator, BranchPythonOperator
from airflow.operators.docker import DockerOperator
from airflow.sensors.filesystem import FileSensor
from airflow.utils.dates import days_ago

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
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

    # Sensors for input file existence
    input_file_sensor = FileSensor(
        task_id='wait_for_reviews_csv',
        filepath='reviews.csv',
        poke_interval=30,
        timeout=300,
        mode='poke',
    )

    # Step 1: load_and_modify_reviews
    load_and_modify_reviews = DockerOperator(
        task_id='load_and_modify_reviews',
        image='<image_for_load_and_modify>',  # Replace with actual image
        command=[
            'process_reviews',
            '--input_pattern', 'reviews.csv',
            '--output_pattern', 'table_data_2.json',
            '--dataset_id', '2',
            '--date_column', 'submission_date',
            '--table_name', 'JOT_'
        ],
        environment={},
        volumes=['/path/to/local/review-data:/data'],  # Adjust mount path
        network_mode='bridge',
        auto_remove=True,
        retries=1,
    )

    # Step 2: detect_language
    detect_language = DockerOperator(
        task_id='detect_language',
        image='<image_for_language_detection>',  # Replace with actual image
        command=[
            'detect_language',
            '--input_file', 'table_data_2.json',
            '--output_file', 'lang_detected_2.json'
        ],
        environment={},
        volumes=['/path/to/local/review-data:/data'],
        network_mode='bridge',
        auto_remove=True,
        retries=1,
    )

    # Step 3: analyze_sentiment
    analyze_sentiment = DockerOperator(
        task_id='analyze_sentiment',
        image='<image_for_sentiment_analysis>',  # Replace with actual image
        command=[
            'analyze_sentiment',
            '--input_file', 'lang_detected_2.json',
            '--output_file', 'sentiment_analyzed_2.json',
            '--model', 'distilbert-base-uncased-finetuned-sst-2-english'
        ],
        environment={},
        volumes=['/path/to/local/review-data:/data'],
        network_mode='bridge',
        auto_remove=True,
        retries=1,
    )

    # Step 4: extract_features
    extract_features = DockerOperator(
        task_id='extract_features',
        image='<image_for_feature_extraction>',  # Replace with actual image
        command=[
            'extract_features',
            '--input_file', 'sentiment_analyzed_2.json',
            '--output_file', 'column_extended_2.json'
        ],
        environment={},
        volumes=['/path/to/local/review-data:/data'],
        network_mode='bridge',
        auto_remove=True,
        retries=1,
    )

    # Step 5: save_enriched_reviews
    save_enriched_reviews = DockerOperator(
        task_id='save_enriched_reviews',
        image='<image_for_save_enriched>',  # Replace with actual image
        command=[
            'save_enriched',
            '--input_file', 'column_extended_2.json',
            '--output_file', 'enriched_data_2.csv'
        ],
        environment={},
        volumes=['/path/to/local/review-data:/data'],
        network_mode='bridge',
        auto_remove=True,
        retries=1,
    )

    # Set task dependencies
    input_file_sensor >> load_and_modify_reviews >> detect_language >> analyze_sentiment >> extract_features >> save_enriched_reviews