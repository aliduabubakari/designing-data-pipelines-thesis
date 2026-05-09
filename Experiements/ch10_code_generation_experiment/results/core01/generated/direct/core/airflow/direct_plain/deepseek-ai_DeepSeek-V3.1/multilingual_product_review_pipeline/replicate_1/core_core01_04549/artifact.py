from airflow import DAG
from airflow.operators.docker_operator import DockerOperator
from airflow.operators.python import BranchPythonOperator
from airflow.sensors.filesystem import FileSensor
from airflow.utils.dates import days_ago
from datetime import timedelta

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

with DAG(
    'multilingual_product_review_analysis_v1',
    default_args=default_args,
    description='Ingest product reviews, detect language, run sentiment analysis, extract features, and save an enriched review dataset.',
    schedule_interval=None,
    start_date=days_ago(1),
    catchup=False,
    tags=['data_science'],
) as dag:

    # Sensors for input files
    wait_for_reviews = FileSensor(
        task_id='wait_for_reviews',
        filepath='reviews.csv',
        mode='reschedule',
        timeout=300,
    )

    # Task 1: load_and_modify_reviews
    load_and_modify_reviews = DockerOperator(
        task_id='load_and_modify_reviews',
        image='unknown_image:latest',  # Replace with actual image
        command='python process.py --input_pattern reviews.csv --output_pattern table_data_2.json --dataset_id 2 --date_column submission_date --table_name JOT_',
        environment={},
        mounts=[],  # Add appropriate mounts if needed
        network_mode='bridge',  # Adjust network mode as needed
        auto_remove=True,
    )

    # Task 2: detect_language
    detect_language = DockerOperator(
        task_id='detect_language',
        image='unknown_image:latest',  # Replace with actual image
        command='python detect_lang.py --input table_data_2.json --output lang_detected_2.json',
        environment={},
        mounts=[],
        network_mode='bridge',
        auto_remove=True,
    )

    # Task 3: analyze_sentiment
    analyze_sentiment = DockerOperator(
        task_id='analyze_sentiment',
        image='unknown_image:latest',  # Replace with actual image
        command='python sentiment.py --input lang_detected_2.json --output sentiment_analyzed_2.json --model distilbert-base-uncased-finetuned-sst-2-english',
        environment={},
        mounts=[],
        network_mode='bridge',
        auto_remove=True,
    )

    # Task 4: extract_features
    extract_features = DockerOperator(
        task_id='extract_features',
        image='unknown_image:latest',  # Replace with actual image
        command='python extract_features.py --input sentiment_analyzed_2.json --output column_extended_2.json',
        environment={},
        mounts=[],
        network_mode='bridge',
        auto_remove=True,
    )

    # Task 5: save_enriched_reviews
    save_enriched_reviews = DockerOperator(
        task_id='save_enriched_reviews',
        image='unknown_image:latest',  # Replace with actual image
        command='python save_enriched.py --input column_extended_2.json --output enriched_data_2.csv',
        environment={},
        mounts=[],
        network_mode='bridge',
        auto_remove=True,
    )

    # Define task dependencies
    wait_for_reviews >> load_and_modify_reviews
    load_and_modify_reviews >> detect_language
    detect_language >> analyze_sentiment
    analyze_sentiment >> extract_features
    extract_features >> save_enriched_reviews